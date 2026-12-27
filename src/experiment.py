"""Shared case selection, policy rendering and prefix boundaries."""
import csv
import hashlib
from pathlib import Path
from dataset import REPLAY_FORMAT, CALL, FEE, MINUTE, ROOT, SIZES, expand, load, require, sha

CONFIG = ROOT/'config'
METHODS = {'oven': 'MemOven', 'fc': 'FaaSCache', 'rc': 'RainbowCake'}
GROUPS = ('all', 'main', 'memory')
DRAIN = 1800
SETUP = 1800
WORKER_SLACK = DRAIN + SETUP + 600


def cases(choice='all'):
    with (CONFIG/'cases.csv').open(newline='') as f:
        rows = list(csv.DictReader(f))
    expected = {f'{src}-{m}-32' for m in METHODS for src in SIZES}
    expected.update(f'azure-{m}-{gb}' for m in ('oven', 'fc') for gb in (28, 30))
    require(len(rows) == 10 and {r['case'] for r in rows} == expected, 'incomplete 10-case matrix')
    for row in rows:
        src, method, gb = row['case'].split('-')
        require((row['input'], row['policy'], row['capacity_gb']) == (src, method+'.cfg', gb),
                'inconsistent case row for '+row['case'])
    if choice in ('fig7', 'fig8', 'fig9', 'fig10'):
        choice = 'main'
    elif choice == 'fig12':
        choice = 'memory'
    if choice == 'all':
        return rows
    if choice == 'main':
        return [r for r in rows if r['capacity_gb'] == '32']
    if choice == 'memory':
        return [r for r in rows if r['input'] == 'azure' and r['policy'] != 'rc.cfg']
    require(choice in expected, 'choose a case, all, main, memory, fig7, fig8, fig9, fig10 or fig12')
    return [r for r in rows if r['case'] == choice]


COMMON = set('policy hard_mib max_load max_create pre_node spread'.split())
PARAMETERS = {
    'fc': COMMON,
    'rc': COMMON | set('rc_alpha quantile window rc_floor rc_warmup_ms pre_retry_ms'.split()),
    'oven': COMMON | set(
        'cap period bucket offset history beta margin_bytes quantum_bytes rate slow_rate '
        'max_proactive tie_band exchange min_extra demand_floor p_factor season lookahead late '
        'mix refresh_us phase_bin urgency residual_strength recurrence recurrence_ahead '
        'smooth_a smooth_b smooth_h first_mass refill_ms fast_per_min'.split()),
}


def policy(row, workers):
    file = CONFIG/row['policy']
    parameters = {}
    for line in file.read_text().splitlines():
        key, value = line.split()
        require(key not in parameters, 'duplicate setting '+key)
        parameters[key] = value
    expected = PARAMETERS[file.stem]
    require(parameters.keys() == expected,
            f'{file.name} has unknown or missing settings {sorted(parameters.keys() ^ expected)}')
    gb = int(row['capacity_gb'])
    require(type(workers) is int and 1 <= workers <= 16 and gb in (28, 30, 32) and parameters['hard_mib'] == '30517'
            and parameters['policy']+'.cfg' == file.name, 'invalid capacity or policy')
    parameters.update(capacity_kb=gb*1000000, pressure_base_kb=0, pressure_ppm=1000000)
    if parameters['policy'] == 'oven':
        # The file describes a 16-worker group. Per-node limits stay fixed.
        for k in ('rate', 'slow_rate'):
            parameters[k] = float(parameters[k]) * workers / 16
        for k in ('max_proactive', 'margin_bytes'):
            parameters[k] = max(1, round(int(parameters[k]) * workers / 16))
    return ''.join(f'{k} {v}\n' for k, v in parameters.items())


def bounds(cfg, seconds):
    full = 60*cfg['duration_minutes']
    require(seconds is None or (type(seconds) is int and 1 <= seconds <= full),
            f'use 1 to {full} measured seconds, excluding warm-up')
    warm = 60*cfg['warmup_minutes']
    return warm, warm + (full if seconds is None else seconds)


def matrix(name, choice='all', seconds=None, workers=None):
    cfg = load(name, workers)
    warm, end = bounds(cfg, seconds)
    for row in cases(choice):
        source = row['input']
        spec = cfg['sources'][source]
        body = policy(row, cfg['workers'])
        yield dict(config=name, case=row['case'], source=source, method=row['policy'][:-4],
                   gb=int(row['capacity_gb']), workers=cfg['workers'], start_min=spec['start_minute'],
                   functions=spec['function_count'], warmup_s=warm, measured_s=end-warm, replay_s=end,
                   max_drain_s=DRAIN, input_sha256=spec.get('expected', {}).get('sha256', 'custom'),
                   policy_sha256=hashlib.sha256(body.encode()).hexdigest())


def header(f):
    fields = f.readline().split()
    require(len(fields) == 6 and fields[0] == REPLAY_FORMAT.encode('ascii'), 'Expected a compatible replay input. Expand the included workload again.')
    warm, end, nf, nr, np = map(int, fields[1:])
    require(0 <= warm < end <= 1440*MINUTE and 0 < nf <= 5000 and 0 < nr <= np, 'bad replay dimensions')
    roster = []
    for i in range(nf):
        row = tuple(map(int, f.readline().split()))
        require(len(row) == 19 and row[0] == i, f'Expected 19 fields for replay function {i}. Expand the included workload again.')
        roster.append(row)
    offset = f.tell()
    require(Path(f.name).stat().st_size == offset+nr*CALL.size+np*FEE.size, 'incomplete replay')
    return warm, end, roster, nr, np-nr, offset


def lower_bound(f, offset, nr, time_us):
    left, right = 0, nr
    while left < right:
        mid = (left+right)//2
        f.seek(offset+CALL.size*mid)
        if CALL.unpack(f.read(CALL.size))[0] < time_us:
            left = mid+1
        else:
            right = mid
    return left


def selection(name, case, seconds, workers, *, cache=None):
    require(case not in GROUPS and not case.startswith('fig'), 'select one case')
    plan = next(matrix(name, case, seconds, workers))
    row = cases(case)[0]
    path, info, hit = expand(name, row['input'], workers=workers, cache=cache)
    with path.open('rb') as f:
        warm, end, roster, nr, carry, pos = header(f)
        stop = plan['replay_s']*1_000_000
        require(warm == plan['warmup_s']*1_000_000 and stop <= end and len(roster) == plan['functions'],
                'configuration and replay header disagree')
        calls = lower_bound(f, pos, nr, stop)
        history = lower_bound(f, pos, nr, warm)
    require(calls > history, 'no measured calls in this prefix. Increase --seconds or select more functions.')
    plan.update(input_sha256=info['stats']['sha256'], input_version=info['dataset_version'],
                input_key=info['cache_key'], requests=calls, measured=calls-history, carry=carry,
                start_us=warm, end_us=stop, full=stop == end,
                base_policy_sha256=sha(CONFIG/row['policy']))
    body = policy(row, workers)
    require(hashlib.sha256(body.encode()).hexdigest()==plan['policy_sha256'],'policy mismatch')
    return path, body, plan
