"""Verify one completed replay, then derive statistics from request-level evidence."""
from array import array
from collections import Counter, defaultdict
import csv
from fractions import Fraction
import heapq
import math
import mmap
from dataset import REPLAY_FORMAT, CALL, FEE, MINUTE, PROGRAMS, directory, read, require, sha
from experiment import header, selection
from memory_audit import observed


def integrate(leases, start, stop, capacity):
    """Independent of the controller. Expirations and arrivals at a tie have no duration."""
    active = []
    prev = start
    raw = peak = raw_area = area = zero = longest = streak = 0
    minimum = capacity
    last = -1

    def interval(t):
        nonlocal area, raw_area, peak, prev, minimum, zero, streak, longest
        t = min(t, stop)
        if t <= prev:
            return
        dt = t-prev
        room = max(0, capacity-raw)
        raw_area += raw*dt
        area += room*dt
        peak = max(raw, peak)
        minimum = min(minimum, room)
        if room == 0:
            zero += dt
            streak += dt
            longest = max(longest, streak)
        else:
            streak = 0
        prev = t

    def expire(t):
        nonlocal raw
        while active and active[0][0] <= t:
            at, kb = heapq.heappop(active)
            interval(at)
            raw -= kb

    require(0 <= start < stop and capacity > 0, 'invalid fee interval or capacity')
    for t, duration, amount in leases:
        if not (0 <= t < stop and last <= t and duration > 0 and amount > 0):
            raise ValueError('invalid or unsorted charge')
        expire(t)
        interval(t)
        raw += amount
        heapq.heappush(active, (t+duration, amount))
        last = t
    expire(stop)
    interval(stop)
    return dict(capacity_kb=capacity, duration_us=stop-start, area_kb_us=area,
                charged_kb_us=raw_area, avg_available_gb=area/(stop-start)/1_000_000,
                min_available_kb=minimum, peak_kb=peak, signed_margin_kb=capacity-peak,
                zero_us=zero, longest_zero_us=longest)


def budget(path, plan):
    with path.open('rb') as f:
        warm, end, roster, nr, carry, offset = header(f)
        f.seek(offset+nr*CALL.size)
        n = plan['requests']+carry
        def rows():
            left = n
            while left:
                batch = min(65536, left)
                yield from FEE.iter_unpack(f.read(batch*FEE.size))
                left -= batch
        return integrate(rows(), warm, plan['end_us'], plan['workers']*plan['gb']*1_000_000)


def verify_ledger(log, plan, expected):
    rows = defaultdict(list)
    for line in log.read_text().splitlines():
        fields = line.split()
        if fields:
            rows[fields[0]].append(fields[1:])
    def one(key):
        require(len(rows[key]) == 1, f'{key} missing or repeated. Rejecting incomplete run.')
        return rows[key][0]
    b, d, end = one('BUDGET'), one('DIRECT'), one('END')
    n, start, stop = plan['requests'], plan['start_us'], plan['end_us']
    dt = stop-start
    require(list(map(int, end[:3])) == [plan['workers'], n, n]
            and int(one('DRAINED')[0]) == n and not rows['ABORT'], 'incomplete controller drain')
    require(len(rows['NODE']) == plan['workers'] and sum(int(r[1]) for r in rows['NODE']) == n
            and all(r[1] == r[2] and int(r[-1]) <= plan['gb']*10**9 for r in rows['NODE']), 'per-worker ledger mismatch')
    require(len(b) == 13 and int(b[0]) == n+plan['carry'] and int(b[2]) == expected['capacity_kb']
            and b[3:5] == ['0','1000000'] and int(b[5]) == dt and int(b[8]) == expected['min_available_kb']
            and int(b[10]) == expected['zero_us'] and d[:2] == [REPLAY_FORMAT, str(plan['carry'])]
            and int(d[2]) == expected['peak_kb'] and int(d[5]) == expected['longest_zero_us'],
            'controller and replay budget bounds differ')
    for field, key in ((6, 'charged_kb_us'), (7, 'area_kb_us')):
        require(math.isclose(float(b[field]), expected[key]/dt, rel_tol=1e-12, abs_tol=1e-6),
                'controller and independent event integrals differ')
    bins = rows['PRESSURE']
    require(len(bins) == (dt+MINUTE-1)//MINUTE and all(
        int(r[0]) == j and int(r[1]) == min(MINUTE, dt-j*MINUTE) for j, r in enumerate(bins))
        and sum(int(r[6]) for r in bins) == expected['zero_us']
        and math.isclose(sum(int(r[1])*float(r[3]) for r in bins), expected['area_kb_us'],
                         rel_tol=1e-11, abs_tol=1e-5), 'minute budget log is incomplete')
    return dict(event_digest=b[1], drain_us=int(end[4]), plans=int(end[3]), max_lag_us=int(b[12]))


def latency(values):
    n = len(values)
    if not n:
        return dict(requests=0, mean_ms=None, p90_ms=None)
    return dict(requests=n, mean_ms=sum(values)/n/1_000,
                p90_ms=sorted(values)[(9*n+9)//10-1]/1_000)


def user_rates(counts, seconds, workers):
    w = Fraction(seconds*workers, 960)
    require(w > 0, 'positive measurement duration required')
    rows = []
    for owner, (cold, n) in sorted(counts.items()):
        if n:
            rows.append((owner, cold, n, Fraction(cold, n), (cold+w)/(n+20*w)))
    require(rows, 'no active users in measurement')
    raw = max(rows, key=lambda r: r[3])[0]
    worst = max(rows, key=lambda r: r[4])[0]
    return [dict(owner=u, cold=c, requests=n, w=float(w), w_num=w.numerator, w_den=w.denominator,
                 raw_pct=float(100*r), smoothed_pct=float(100*s), worst_raw=int(u == raw),
                 worst_smoothed=int(u == worst)) for u, c, n, r, s in rows]


def cdf(hist, n):
    require(n > 0 and sum(hist.values()) == n and min(hist) >= 0, 'wrong CDF denominator')
    cumulative = 0
    rows = []
    for t in sorted(set(range(1201)) | hist.keys()):
        cumulative += hist.get(t, 0)
        rows.append((t, cumulative))
    return rows


def responses(path, trace, plan):
    counts = defaultdict(lambda: [0, 0])
    samples = [array('q') for _ in PROGRAMS]
    all_samples = array('q')
    hist, layers, per_worker = Counter(), Counter(), Counter()
    n, lo, hi = plan['requests'], plan['start_us'], plan['end_us']
    seen = bytearray(n+1)
    warm_done_late = measured_done_late = 0
    with trace.open('rb') as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as rr, path.open(newline='') as out:
        warm, end, roster, nr, carry, offset = header(f)
        require(lo == warm and hi <= end and n <= nr and carry == plan['carry'], 'wrong replay boundary')
        reader = csv.reader(out)
        fields = ('rid input f owner kind scale scheduled arrival dispatch ready send response worker id pid '
                  'mode layer path avail guest cpu hash').split()
        require(next(reader, None) == fields, 'bad response columns')
        for line in reader:
            if len(line) != len(fields) or line[15] not in ('K', 'P'):
                raise ValueError('incomplete response or bad mode')
            (rid, key, fn, owner, kind, scale, t, arrival, dispatch, ready, send, done, worker, slot,
             pid, layer, route, avail, guest, cpu, value) = map(int, line[:15]+line[16:])
            if not 1 <= rid <= n or seen[rid]:
                raise ValueError(f'duplicate or out-of-range rid {rid}')
            seen[rid] = 1
            if (CALL.unpack_from(rr, offset+(rid-1)*CALL.size) != (t, key, fn, scale)
                    or roster[fn][1:3] != (owner, kind) or not (0 <= t < hi)):
                raise ValueError(f'replay request mismatch at rid {rid}')
            if not (t <= arrival <= dispatch <= send <= done and 0 <= ready <= send and
                    1 <= worker <= plan['workers'] and slot > 0 and pid > 0 and 0 <= layer <= 3 and
                    0 <= route <= 3 and avail in (0, 1) and min(cpu, guest) >= 0 and 0 <= value < 2**64):
                raise ValueError(f'invalid response lifecycle at rid {rid}')
            per_worker[worker] += 1
            if t < lo:
                warm_done_late += done >= lo
                continue
            measured_done_late += done >= hi
            dt = done-t
            samples[kind].append(dt)
            all_samples.append(dt)
            hist[(dt+999)//1000] += 1
            counts[owner][0] += layer < 3
            counts[owner][1] += 1
            layers[layer] += 1
    measured = len(all_samples)
    require(seen.count(1) == n and measured == plan['measured'] and measured, 'missing responses or wrong denominator')
    cold = sum(layers[i] for i in range(3))
    return dict(requests=n, measured=measured, warmup=n-measured,
                warm_done_after_start=warm_done_late, measured_done_after_end=measured_done_late,
                cold=cold, cold_pct=100*cold/measured, layers=[layers[k] for k in range(4)],
                responses_per_worker=[per_worker[i+1] for i in range(plan['workers'])],
                overall=latency(all_samples), programs={k: latency(v) for k,v in zip(PROGRAMS,samples)},
                cdf=cdf(hist, measured), users=user_rates(counts, plan['measured_s'], plan['workers']))


def collected_files(folder, workers):
    """Match each locally collected log against the receipt written before remote removal."""
    path = folder/'files.json'
    require(path.is_file() and not path.is_symlink(), 'missing collection receipt')
    files = read(path)
    require(isinstance(files, dict) and files, 'empty collection receipt')
    found = set()
    for name in ['controller', *[f'worker{i}' for i in range(1, workers+1)]]:
        root = folder/name
        require(root.is_dir() and not root.is_symlink(), 'missing or linked role directory')
        for p in root.rglob('*'):
            require(not p.is_symlink(), 'unexpected result link')
            if p.is_file():
                key = str(p.relative_to(folder))
                require(files.get(key) == sha(p), 'changed collected evidence: '+key)
                found.add(key)
    require(found == set(files), 'missing local evidence listed in files.json')
    return sha(path)


def verify(folder, state):
    require(state.get('stopped') and state.get('collected') and state.get('cleaned'),
            'incomplete collection or cleanup')
    run, plan = state['run'], state['plan']
    out = folder/'controller/output'
    inventory = collected_files(folder, plan['workers'])
    info = read(out/'run.json')
    path, body, frozen = selection(plan['config'], plan['case'], plan['measured_s'], plan['workers'])
    require(plan == frozen and all(info.get(k) == v for k, v in plan.items()) and info['run'] == run
            and info['status'] == 'drained' and info['exit_code'] == 0 and info['broker_stop'] == 'stopped'
            and info['broker']['topics'] == 2*plan['workers'] and info['broker']['status'] == 'ready',
            'incomplete or inconsistent attempt')
    require((out/'policy.cfg').read_text() == body and sha(out/'nodes.json') == info['nodes_sha256']
            and read(out/'nodes.json') == state['nodes'], 'policy or topology mismatch')
    for file in ('config.json', 'azure.csv', 'r1.csv'):
        require(sha(directory(plan['config'])/file) == sha(out/'config'/file), 'saved mapping differs')
    evidence = responses(out/'responses.csv', path, plan)
    expected = budget(path, plan)
    evidence['budget'] = expected
    evidence['ledger'] = verify_ledger(out/'controller.log', plan, expected)
    ops = Counter()
    peaks = []
    phases, receipts = [], {}
    with path.open('rb') as stream:
        roster = header(stream)[2]
    controller = read(folder/'controller/resources.json')
    master = state['nodes']['controller']
    require(controller['synced'] == 'yes' and controller['cpus'] == master['cpus']+[master['broker_cpu']],
            'controller clock or CPU allocation missing')
    guest = controller['guest_sha256']
    for i, calls in enumerate(evidence['responses_per_worker'], 1):
        root = folder/f'worker{i}'
        work = root/f'work{i}'
        resource = read(root/'resources.json')
        audit, acks = read(work/'audit.json'), read(out/f'acks-{i}.json')
        scope = (work/'scope.log').read_text().splitlines()
        require(f'SCOPE_LIMIT {30517<<20}' in scope and 'SCOPE_EXIT 0' in scope
                and 'SCOPE_EVENT oom 0' in scope and 'SCOPE_EVENT oom_kill 0' in scope
                and all(line.split()[-1] == '0' for line in scope if line.startswith('SCOPE_EVENT oom'))
                and sum(line.startswith('SCOPE_PEAK ') for line in scope) == 1
                and all(line.split()[1]=='unavailable' or int(line.split()[1])<=30517<<20
                        for line in scope if line.startswith('SCOPE_PEAK '))
                and not any(line.startswith('RESIDUAL') for line in scope), f'worker {i} scope did not drain')
        require(guest == resource['guest_sha256'] and resource['synced'] == 'yes'
                and resource['cpus'] == audit['cpus'] == state['nodes']['workers'][i-1]['cpus']
                and len(audit['prep'])*4 == len(audit['cpus']) and set(audit['prep']) <= set(audit['cpus'])
                and audit['mode'] == 'containerd' and audit['cpu_max'] == [5000, 10000]
                and audit['nominal_end']==0 and audit['nominal_peak']<=audit['nominal_limit']==plan['gb']*10**9
                and audit['reserved_peak_mib']<=30517 and all(0<p[4]<=p[5] for p in audit['phases'])
                and audit['peak_bytes'] <= audit['memory_max'] == 30517<<20, f'worker {i} resource mismatch')
        require(audit['run'] == acks['run'] == run and audit['worker'] == acks['worker'] == i
                and audit['status'] == 'drained' and audit['ops'] == acks['ops']
                and audit['commands'] == audit['replies'] == audit['delivered'] == acks['commands']
                == sum(audit['ops'].values()) and audit['ops']['STOP'] == 1 and audit['ops'].get('R', 0) == calls
                and audit['duplicates'] == acks['duplicates'] == audit['live'] == audit['reserved_mib'] == 0,
                f'worker {i} replies, acknowledgements or live instances inconsistent')
        receipts[i] = audit
        phases.append(observed(work/'memory.csv', audit, roster))
        ops.update(audit['ops'])
        peaks.append(audit['peak_bytes'])
    from command_audit import transactions
    evidence['transactions'] = transactions(out, plan, receipts)
    evidence['worker_memory'] = phases
    evidence['files_sha256'] = inventory
    evidence.update(commands=sum(ops.values()), ops=dict(ops), peak_bytes=peaks, response_sha256=sha(out/'responses.csv'))
    return evidence
