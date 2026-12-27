"""Check observed worker phases against the profiles in the selected replay."""
from collections import Counter
import csv

from dataset import require, sha

FIELDS = ('seq id pid f kind op batch phase cap peak post post_cap post_peak vm_size worker_bytes').split()
TRANSITIONS = {('C', 'P', 'P'), ('I', 'P', 'P'), ('R', 'R', 'K'),
               ('L', 'P', 'runtime'), ('L', 'K', 'runtime'), ('B', 'runtime', 'base')}


def observed(path, audit, roster):
    """Recompute counts and peaks for each function, phase and execution batch."""
    seen = bytearray(audit['commands']+1)
    by_phase, ops = {}, Counter()
    maximum, load, records = 0, 0, 0
    with path.open(newline='') as f:
        reader = csv.reader(f)
        require(next(reader, None) == FIELDS, 'invalid memory log header')
        for row in reader:
            if len(row) != len(FIELDS):
                raise ValueError('incomplete memory record')
            seq, slot, pid, fid, kind = map(int, row[:5])
            op, batch, before, after = row[5], int(row[6]), row[7], row[10]
            cap, peak = map(int, row[8:10])
            post, current, vm, used = map(int, row[11:])
            if not (0 < seq < len(seen)-1 and not seen[seq] and slot > 0 and pid > 0
                    and 0 <= fid < len(roster) and roster[fid][2] == kind
                    and (op, before, after) in TRANSITIONS and batch > 0):
                raise ValueError(f'unexpected or repeated memory record at sequence {seq}')
            seen[seq] = 1
            ops[op] += 1
            base, runtime, p, k, fixed, step = roster[fid][12:18]
            limits = {'base':base, 'runtime':runtime, 'P':p, 'K':k, 'R':k+fixed+step*batch}
            if not (0 < base < runtime < p < k < limits['R'] and 0 < vm <= post
                    and 0 < used <= audit['nominal_peak'] <= audit['nominal_limit']):
                raise ValueError(f'bad memory profile or worker reservation at sequence {seq}')
            for stage, limit, value in ((before, cap, peak), (after, post, current)):
                if not (limit == limits[stage] and 0 < value <= limit):
                    raise ValueError(f'incorrect {stage} limit or peak at sequence {seq}')
                key = (fid, stage, batch if stage == 'R' else 0)
                entry = by_phase.setdefault(key, [0, 0, limit])
                entry[0] += 1
                entry[1] = max(value, entry[1])
                maximum = max(maximum, value)
                load = max(load, value / limit)
            records += 1
    require(all(ops[op] == audit['ops'].get(op, 0) for op in 'CIRLB'),
            'memory records do not cover all observed guest operations')
    require([[*k, *a] for k, a in sorted(by_phase.items())] == audit['phases'],
            'memory records disagree with worker phase totals')
    return dict(records=records, peak_bytes=maximum, peak_fraction=load, phases=sorted({k[1] for k in by_phase}),
                function_count=len({k[0] for k in by_phase}), sha256=sha(path))
