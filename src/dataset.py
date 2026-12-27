"""Expand final compact workload tables into canonical little-endian replay streams."""
import csv
import fcntl
import hashlib
from itertools import accumulate
import json
from pathlib import Path
import re
import shutil
import struct
import sys
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / 'data'
PRESETS = ('3h4', '3h16', '24h16')
SIZES = {'azure': 5000, 'r1': 2000}
PROGRAMS = ('Format', 'REST', 'Float', 'MatMul', 'Primes', 'Image', 'JSON', 'Pyaes', 'Chameleon')
VERSION = 'version-ae'
REPLAY_FORMAT = 'RRAE'
RANK_RULE = 'sha256-rank-ae'
MINUTE = 60_000_000
BLOCK = 15 * MINUTE
CALL = struct.Struct('<qQii')
FEE = struct.Struct('<qqI')
SPEC = ('workload_id program program_id runtime_group_id guest_base_mib guest_library_mib handler_mib '
        'scratch_mib base_init_us runtime_init_us function_init_us warm_exec_us '
        'prewarm_bytes keepalive_bytes exec_fixed_bytes exec_per_item_bytes')


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def sha(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def save(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n')


def read(path):
    return json.loads(path.read_text())


def table(path, columns, *, sparse=False):
    with path.open(newline='') as f:
        rows = csv.reader(f)
        header = columns.split()
        require(next(rows, None) == header, f'{path}: expected columns {columns}')
        previous = -1
        for i, row in enumerate(rows):
            valid = len(row) == len(header) and row[0].isascii() and row[0].isdigit()
            if sparse:
                require(valid and previous < int(row[0]) < 2**31, f'{path}:{i+2}: workload IDs must increase')
                previous = int(row[0])
                yield row
                continue
            require(valid and row[0] == str(i),
                    f'{path}:{i+2}: duplicate, missing or unordered {header[0]}, expected {i}')
            yield row


def directory(name):
    require(re.fullmatch('[A-Za-z0-9][A-Za-z0-9_-]{0,39}', name),
            'use a 1-40 character configuration name with letters, digits, - or _')
    return ROOT / ('config' if name in PRESETS else 'custom') / name


def check(cfg, name, workers=None):
    require(cfg['name'] == name and cfg['dataset_version'] == VERSION == (DATA/'VERSION').read_text().strip(),
            'configuration name or dataset version mismatch, re-create the configuration')
    n, minutes, warm = (cfg[k] for k in ('workers', 'duration_minutes', 'warmup_minutes'))
    require(type(cfg.get('selection_seed')) is int and
            cfg.get('selection_rule') == ('fixed-map' if name in PRESETS else RANK_RULE),
            'unexpected mapping rule. Restore the supplied presets or re-create the custom configuration.')
    require(type(n) is int and 1 <= n <= 16, 'choose 1 to 16 workers')
    require(workers is None or workers == n,
            f'{name} needs {n} workers, inventory selects {workers}. Select the matching topology.')
    require(type(minutes) is int and 1 <= minutes <= 1440, 'minutes must be in [1,1440]')
    require(type(warm) is int and 0 <= warm <= 1439, 'warmup must be a nonnegative number of minutes')
    require(set(cfg['sources']) == set(SIZES), 'specify both azure and r1')
    for src, size in SIZES.items():
        s = cfg['sources'][src]
        t, m = s['start_minute'], s['function_count']
        require(type(t) is int and 0 <= t and t + minutes <= 1440,
                f'{src}: choose a start in [0,{1440-minutes}] to stay inside the day')
        require(warm <= t, f'{src}: insufficient history. Reduce warmup or use start >= {warm}.')
        require(type(m) is int and 1 <= m <= size, f'{src}: select between 1 and {size} functions')
        require(s['mapping_file'] == src + '.csv', f'{src}: mapping must be {src}.csv beside config.json')


def load(name, workers=None):
    root = directory(name)
    path = root/'config.json'
    require(path.is_file(), f'{name}: use a preset or save a configuration with create first')
    cfg = read(path)
    check(cfg, name, workers)
    for src, spec in cfg['sources'].items():
        ids = [int(row[1]) for row in table(root/spec['mapping_file'], 'local_function_id function_id')]
        require(len(ids) == spec['function_count'], f'{src}: missing or extra ID, expected {spec["function_count"]} rows')
        require(len(ids) == len(set(ids)), f'{src}: duplicate function_id in {spec["mapping_file"]}')
        require(min(ids) >= 0 and max(ids) < SIZES[src],
                f'{src}: function_id must be in [0,{SIZES[src]-1}]')
        spec['ids'] = ids
    return cfg


def create(name, workers, minutes, warmup, starts, counts, seed):
    """Pick entire identities once. The saved maps are authoritative on reload."""
    require(name not in PRESETS, 'choose a new name, presets are read-only')
    dest = directory(name)
    require(not dest.exists(), f'{dest}: already exists. Reuse its name with expand or pick a new name.')
    cfg = dict(name=name, workers=workers, duration_minutes=minutes, warmup_minutes=warmup, dataset_version=VERSION,
               selection_seed=seed, selection_rule=RANK_RULE, sources={})
    for src in SIZES:
        cfg['sources'][src] = dict(start_minute=starts[src], function_count=counts[src], mapping_file=src+'.csv')
    check(cfg, name)
    dest.parent.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest.parent) as tmp:
        stage = Path(tmp)/name
        stage.mkdir()
        for src, total in SIZES.items():
            def rank(i):
                return hashlib.sha256(f'{VERSION}:{src}:{seed}:{i}'.encode()).digest()
            ids = sorted(sorted(range(total), key=rank)[:counts[src]])
            with (stage/(src+'.csv')).open('w', newline='') as f:
                out = csv.writer(f, lineterminator='\n')
                out.writerow(('local_function_id', 'function_id'))
                out.writerows(enumerate(ids))
        save(stage/'config.json', cfg)
        stage.rename(dest)
    return dest


def roster(src, ids):
    profiles = {}
    memory = read(DATA/'memory.json')
    base = memory['base_bytes']
    groups = {x['runtime_group_id']: x['runtime_bytes'] for x in memory['groups']}
    require(len(groups)==len(memory['groups']) and type(base) is int and base>0, 'invalid memory groups')
    for row in table(DATA/'workloads.csv', SPEC, sparse=True):
        kind = int(row[2])
        require(0 <= kind < len(PROGRAMS) and row[1] == PROGRAMS[kind], 'unknown program')
        p = tuple(map(int,row[2:]))
        runtime = groups[p[1]]
        require(base < runtime < p[10] < p[11] and p[12]>=0 and p[13]>0, 'invalid nominal memory')
        profiles[int(row[0])] = (*p[:10], base, runtime, *p[10:], int(row[0]))
    fields = 'function_id user_id workload_id' + (' memory_kb duration_us' if src == 'azure' else '')
    parents = [tuple(map(int, r[1:])) for r in table(DATA/(src+'.csv'), fields)]
    require(len(parents) == SIZES[src], f'{src}: incomplete parent roster')
    mapped = [None] * len(parents)
    header = bytearray()
    for local, parent in enumerate(ids):
        owner, spec, *fixed = parents[parent]
        require(owner >= 0 and spec in profiles, 'invalid owner or workload')
        shape = profiles[spec]
        header.extend((' '.join(map(str, [local, owner, *shape])) + '\n').encode('ascii'))
        mapped[parent] = (local, *fixed)
    return mapped, header


def block_records(archive, index, src):
    """Decode one 15-minute column block without interpreting keys as floats."""
    buf = memoryview(archive.read(f'{index:02}.bin'))
    n, remainder = divmod(len(buf), 16 if src == 'azure' else 28)
    require(not remainder and sys.byteorder == 'little', 'expected intact little-endian workload blocks')
    times = accumulate(buf[:4*n].cast('I'), initial=index*BLOCK)
    next(times)
    columns = [times, buf[4*n:12*n].cast('Q'), buf[12*n:14*n].cast('H'), buf[14*n:16*n].cast('H')]
    if src == 'r1':
        columns.extend((buf[16*n:20*n].cast('I'), buf[20*n:].cast('Q')))
    return zip(*columns, strict=True)


def write_replay(cfg, src, path):
    spec = cfg['sources'][src]
    mapped, roster_bytes = roster(src, spec['ids'])
    warm = cfg['warmup_minutes'] * MINUTE
    lo = spec['start_minute']*MINUTE - warm
    end = warm + cfg['duration_minutes']*MINUTE
    hi = lo + end
    calls = measured = carry = 0
    with zipfile.ZipFile(DATA/(src+'.zip')) as archive, \
         tempfile.TemporaryFile(dir=path.parent) as body, \
         tempfile.TemporaryFile(dir=path.parent) as fees:
        # Leases may span multiple blocks. Include all same-day history.
        require(archive.namelist() == [f'{i:02}.bin' for i in range(96)], 'expected 96 ordered day blocks')
        for part in range((hi-1)//BLOCK + 1):
            last = (part*BLOCK, -1)
            request_bytes, fee_bytes = bytearray(), bytearray()
            for row in block_records(archive, part, src):
                t, key, parent, batch = row[:4]
                if (t, key) <= last or t >= (part+1)*BLOCK:
                    raise ValueError(f'{src} block {part}: invalid time or input_seed order')
                last = (t, key)
                if t >= hi:
                    break
                if parent >= len(mapped):
                    raise ValueError(f'{src}: unknown parent in block {part}')
                match = mapped[parent]
                if match is None:
                    continue
                local = match[0]
                kb, duration = match[1:] if src == 'azure' else row[4:]
                if not (0 < duration < 2**62 and kb > 0 and 0 < batch <= 20000):
                    raise ValueError(f'{src} block {part}: invalid charge or batch')
                if t < lo:
                    if t + duration > lo:
                        fee_bytes.extend(FEE.pack(0, t + duration - lo, kb))
                        carry += 1
                    continue
                dt = t - lo
                request_bytes.extend(CALL.pack(dt, key, local, batch))
                fee_bytes.extend(FEE.pack(dt, duration, kb))
                calls += 1
                measured += dt >= warm
            body.write(request_bytes)
            fees.write(fee_bytes)
        require(measured, f'{src}: empty measurement. Select more functions or a different interval.')
        with path.open('xb') as dest:
            dest.write(f'{REPLAY_FORMAT} {warm} {end} {len(spec["ids"])} {calls} {calls+carry}\n'.encode())
            dest.write(roster_bytes)
            for section in (body, fees):
                section.seek(0)
                shutil.copyfileobj(section, dest, 1 << 20)
    return dict(sha256=sha(path), total_requests=calls, measured_requests=measured, carry_in_charges=carry)


def expand(name, src, *, workers=None, cache=None):
    cfg = load(name, workers)
    require(src in SIZES, 'select azure or r1')
    spec = cfg['sources'][src]
    require(set(spec) <= {'function_count', 'mapping_file', 'start_minute', 'expected', 'ids'},
            'Unexpected input fields. Expand the configuration from the included workload.')
    inputs = [DATA/'VERSION',DATA/'memory.json', DATA/'workloads.csv', DATA/(src+'.csv'), DATA/(src+'.zip'),
              directory(name)/'config.json', directory(name)/spec['mapping_file'], Path(__file__)]
    hashes = {str(p.resolve().relative_to(ROOT)): sha(p) for p in inputs}
    key = hashlib.sha256(json.dumps(hashes, sort_keys=True).encode()).hexdigest()
    dest = (cache or ROOT/'cache')/VERSION/name/src/key
    dest.mkdir(parents=True, exist_ok=True)
    path, meta = dest/f'input.{REPLAY_FORMAT}', dest/'input.json'
    with (dest/'lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if path.is_file() and meta.is_file():
            try:
                old = read(meta)
                if (old['files'] == hashes and old['bytes'] == path.stat().st_size
                        and old['name']==name and old['source']==src
                        and old['cache_key']==key and old['dataset_version']==VERSION
                        and old['stats']['sha256'] == sha(path)
                        and ('expected' not in spec or old['stats'] == spec['expected'])):
                    return path, old, True
            except (KeyError, TypeError, ValueError):
                pass
        with tempfile.TemporaryDirectory(dir=dest) as tmp:
            partial = Path(tmp)/path.name
            stats = write_replay(cfg, src, partial)
            if 'expected' in spec:
                require(stats == spec['expected'], f'{name}/{src}: replay digest or counts differ from preset, verify SHA256SUMS')
            info = dict(name=name, source=src, dataset_version=VERSION, files=hashes, cache_key=key,
                        bytes=partial.stat().st_size, stats=stats)
            save(Path(tmp)/meta.name, info)
            partial.replace(path)
            (Path(tmp)/meta.name).replace(meta)
        return path, info, False
