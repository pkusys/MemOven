"""Byte-verified downloads of public build files and closed controller output.

A pack command runs once, inside a deployment. Only immutable reads can be retried.
Memory is bounded by a small batch of chunks, even for a day of responses.
"""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import re
import secrets
import threading
import time

from dataset import require

CHUNK = 2 << 20
STREAMS = 6
MIN_READ = 256 << 10


def copy_blocks(local, length, expected, reader):
    require(length >= 0 and re.fullmatch('[a-f0-9]{64}', expected), 'invalid controller archive receipt')
    digest = hashlib.sha256()
    with ThreadPoolExecutor(STREAMS) as pool:
        for start in range(0,length,STREAMS*CHUNK):
            offsets = range(start, min(length, start+STREAMS*CHUNK), CHUNK)
            for offset, blob in zip(offsets, pool.map(reader,offsets)):
                require(len(blob) == min(CHUNK,length-offset), 'truncated controller archive')
                digest.update(blob)
                local.write(blob)
    require(digest.hexdigest() == expected, 'download SHA-256 mismatch. Check the connection and disk.')


def fetch(cluster, command, local, *, run=None):
    """Use a private temporary file inside the current run or deployment."""
    guard = (f'test "$(cat .release)" = {cluster.stamp}; '
             'test ! -L deployment.lock; ')
    lock = 'exec 9>>deployment.lock; flock -w 30 9 || { echo "Deployment busy" >&2; exit 1; }; '
    directory = ''
    if run:
        require(re.fullmatch(r'r[0-9a-f]{16}',run), 'invalid run ID')
        directory = f'runs/{run}/'
        guard += ('test ! -L runs; '
                  f'test ! -L runs/{run}; test -d runs/{run} || exit 0; test -O runs/{run}; ')
    else:
        guard += 'test ! -d runs; '
    path = directory+'.transfer-'+secrets.token_hex(12)
    pack = (guard+lock+f'test ! -e {path}; test ! -L {path}; set -C; '
            f'( {command} ) > {path}; stat -c "%s" {path}; sha256sum -- {path}')
    fields = cluster.request(0,pack,timeout=7200 if run else 600).decode().split()
    if run and not fields:
        # No role directory was created on this node during a failed setup.
        return 0
    require(len(fields) == 3 and fields[0].isdigit() and fields[2] == path, 'invalid archive receipt')
    size = int(fields[0])
    check = (guard+f'test -f {path}; test ! -L {path}; test -O {path}; '
             f'test "$(stat -c %s {path})" = {size}; ')

    # Reduce the read size on a slow link. An incomplete range is discarded.
    # All threads share the smaller limit for subsequent reads from this archive.
    max_read = CHUNK
    limit_lock = threading.Lock()

    def read_range(offset, remaining):
        nonlocal max_read
        for attempt in range(6):
            with limit_lock:
                length = min(remaining, max_read)
            cmd = (check+f'dd if={path} bs=64K iflag=skip_bytes,count_bytes '
                   f'skip={offset} count={length} status=none')
            try:
                data = cluster.request(0,cmd,timeout=180)
                if len(data) == length:
                    return data
            except RuntimeError as error:
                if 'exited 255.' not in str(error) and 'timed out' not in str(error):
                    raise
            with limit_lock:
                max_read = min(max_read, max(MIN_READ, length//2))
            if attempt != 5:
                time.sleep(1+attempt)
        raise RuntimeError(f'controller transfer interrupted at byte {offset}. Check SSH before recovery.')

    def block(offset):
        stop = min(offset+CHUNK, size)
        parts = []
        while offset < stop:
            data = read_range(offset,stop-offset)
            parts.append(data)
            offset += len(data)
        return b''.join(parts)

    try:
        copy_blocks(local,size,fields[1],block)
    finally:
        # A failed unlink leaves only this private snapshot for cleanup or purge.
        try:
            cluster.request(0,check+f'unlink -- {path}',timeout=60)
        except RuntimeError:
            print('Temporary archive retained in the deployment until cleanup or purge.', flush=True)
    print(f'DOWNLOADED {size} bytes SHA256 {fields[1]}', flush=True)
    return size
