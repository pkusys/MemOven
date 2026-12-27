"""Order deterministic guest answers by request ID, independent of completion order."""
import csv
import hashlib
from pathlib import Path
import struct
import subprocess
import tempfile

from dataset import PROGRAMS, ROOT, require
from experiment import header, selection


def fingerprint(path, count):
    """Run after metrics.verify, which also checks the complete request ID set."""
    values = bytearray(8 * count)
    seen = bytearray(count)
    with path.open('rb') as stream:
        next(stream)
        for line in stream:
            rid = int(line.split(b',', 1)[0])
            require(1 <= rid <= count, 'invalid request ID in answer vector')
            require(not seen[rid - 1], 'duplicate request ID in answer vector')
            seen[rid - 1] = 1
            value = int(line.rsplit(b',', 1)[1])
            require(0 <= value < 2**64, 'expected an unsigned 64-bit guest return')
            struct.pack_into('<Q', values, (rid - 1) * 8, value)
    require(all(seen), 'incomplete answer vector')
    return hashlib.sha256(values).hexdigest()


def spot_check(folder, plan):
    """Re-execute at most one measured call per active program in a fresh guest."""
    trace, _, expected = selection(plan['config'], plan['case'], plan['measured_s'], plan['workers'])
    require(plan == expected, 'spot check requires the original input')
    with trace.open('rb') as source:
        roster = header(source)[2]
    samples = {}
    with (folder/'controller/output/responses.csv').open(newline='') as f:
        for row in csv.DictReader(f):
            if plan['start_us'] <= int(row['scheduled']) < plan['end_us']:
                k = int(row['kind'])
                if k not in samples or int(row['rid']) < int(samples[k]['rid']):
                    samples[k] = row
    require(samples, 'no active program to check')
    build = ROOT/'build'
    build.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=build) as tmp:
        guest = Path(tmp)/'guest'
        src = ROOT/'src'
        subprocess.run(['g++', '-std=c++17', '-O3', '-pthread', '-static', str(src/'tile_cache.cpp'),
                        '-Wl,--wrap=uncompress', str(src/'guest.cpp'), str(src/'workload.cpp'),
                        '-lcrypto', '-lz', '-ldl', '-o', str(guest)], check=True)
        checked = {}
        for kind, row in sorted(samples.items()):
            fid = int(row['f'])
            function = roster[fid]
            require(function[2] == kind, 'program does not match the replay function')
            # Exercise the guest with the same profile and phase limits as the worker.
            scale = int(row['scale'])
            prewarm, keepalive, fixed, per_item = function[14:18]
            execution = keepalive + fixed + scale * per_item
            args = (fid, kind, *function[3:8], scale, int(row['input']), 0)

            def frame(op, during, after):
                return ' '.join(map(str, (op, *args, during, after))) + '\n'

            message = frame('I', prewarm, prewarm) + frame('R', execution, keepalive)
            answer = subprocess.run([guest], input=message, text=True,
                                    stdout=subprocess.PIPE, check=True, timeout=120)
            lines = answer.stdout.splitlines()
            require(len(lines) == 3 and lines[0].startswith('BOOT ') and lines[1].startswith('I ')
                    and lines[2].startswith('R ') and lines[2].split()[1] == row['hash'],
                    f"guest return mismatch for {PROGRAMS[kind]} at request {row['rid']}")
            checked[PROGRAMS[kind]] = int(row['rid'])
    return checked
