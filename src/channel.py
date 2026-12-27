"""Deployment-side SSH channel for a single replay role.

Only the initial SSH session may send input. After the handshake a bounded
systemd scope records public status lines and the original process exit code.
Observers can read completed lines from an offset but cannot start a role.
"""
import json
import os
from pathlib import Path
import re
import select
import subprocess
import sys
import time

from dataset import require, save, read

BASE = Path(__file__).resolve().parents[1]


def unit(run, i):
    return f'memoven-{run}-io{i}.scope'


def role_unit(run, i):
    return f'memoven-{run}-' + (f'w{i}' if i else 'head') + '.scope'


def valid(line, run, i):
    if i:
        return line == f'MEMOVEN_DRAINED {run} {i}\n'
    return re.fullmatch(rf'(?:DRAINED {run}|RUNNING {run} [0-9]+)\n', line) is not None


def owned(path):
    require(path.is_dir() and not path.is_symlink() and path.stat().st_uid == os.getuid(),
            'unexpected session directory')


def idle_login(limit):
    """Allow the user session to outlive individual observer connections."""
    end = time.monotonic()+limit
    while time.monotonic() < end:
        if not select.select([sys.stdin],[],[],75)[0] or sys.stdin.readline() != 'PING\n':
            return
        print('ALIVE', flush=True)


def launch(home, run, i, limit):
    require(Path('/proc/self/cgroup').read_text().strip().endswith('/'+unit(run,i)),
            'status channel requires a bounded user scope')
    home.parent.mkdir(mode=0o700, exist_ok=True)
    owned(home.parent)
    home.mkdir(mode=0o700)
    command = ['python3','-BS','src/role.py',run,str(i)]
    if not i:
        command = ['systemd-run','--user','--scope','--quiet','--collect','--unit='+role_unit(run,i),
                   '-p',f'RuntimeMaxSec={limit-300}',*command]
    rd, wr = os.pipe()
    if os.fork():
        os.close(wr)
        # Leave the SSH command only after its single-use handshake was forwarded.
        os._exit(0 if os.read(rd,1) == b'1' else 1)
    os.close(rd)
    os.setsid()
    info = dict(run=run, role=i, attached=False)

    def record():
        save(home/'state.tmp',info)
        (home/'state.tmp').replace(home/'state.json')

    record()
    with (home/'stderr').open('xb',buffering=0) as err, (home/'status').open('xb',buffering=0) as out:
        proc = subprocess.Popen(command,stdin=subprocess.PIPE,stdout=subprocess.PIPE,
                                stderr=err,start_new_session=True)

        def send():
            data = sys.stdin.buffer.readline()
            require(data.endswith(b'\n'), 'setup channel closed')
            proc.stdin.write(data)
            proc.stdin.flush()

        def forward(prefix):
            line = proc.stdout.readline()
            require(line.startswith(prefix) and line.endswith(b'\n'), 'role setup failed')
            sys.stdout.buffer.write(line)
            sys.stdout.buffer.flush()

        try:
            send()
            if i:
                forward(b'CSR ')
                send()
                forward(f'MEMOVEN_READY {run} {i}\n'.encode())
            else:
                send()
                forward(b'BUNDLES ')
                send()
            proc.stdin.close()
            info['attached'] = True
            record()
            print('ATTACHED',run,i,flush=True)
            with open(os.devnull,'rb+') as devnull:
                for fd in (0,1,2):
                    os.dup2(devnull.fileno(),fd)
            os.write(wr,b'1')
            os.close(wr)
            for line in proc.stdout:
                require(valid(line.decode('ascii'),run,i), 'unexpected status after setup')
                out.write(line)
            info.update(exit=proc.wait(),size=out.tell())
            record()
        except BaseException as exc:
            info.update(exit=1,size=out.tell(),error=type(exc).__name__)
            record()
            try:
                proc.stdin.close()
                proc.wait(timeout=5)
            except (OSError,subprocess.TimeoutExpired):
                pass
            if not info['attached']:
                sys.stderr.buffer.write((home/'stderr').read_bytes()[-4096:])
                sys.stderr.buffer.flush()
            os._exit(1)


def watch(home, run, i, offset):
    """Never forward partial lines. The caller acknowledges only complete JSON packets."""
    owned(home.parent)
    owned(home)
    end = time.monotonic()+900
    heartbeat = 0
    with (home/'status').open('rb') as f:
        require(0 <= offset <= os.fstat(f.fileno()).st_size, 'bad offset')
        if offset:
            f.seek(offset-1)
            require(f.read(1)==b'\n', 'unaligned offset')
        while True:
            state = read(home/'state.json')
            require(state['attached'] and (state['run'],state['role']) == (run,i),
                    'channel identity or setup mismatch')
            data = f.read()
            complete = data[:data.rfind(b'\n')+1]
            f.seek(offset+len(complete))
            now = time.monotonic()
            done = 'exit' in state
            if complete or done or now >= heartbeat or now >= end:
                item = dict(run=run,role=i,offset=offset,data=complete.decode('ascii'))
                if done:
                    require(f.tell()==state['size'], 'truncated status stream')
                    item.update(exit=state['exit'],size=state['size'])
                    if state['exit']:
                        with (home/'stderr').open('rb') as err:
                            err.seek(max(0,os.fstat(err.fileno()).st_size-4096))
                            item['error'] = err.read().decode(errors='replace')
                print(json.dumps(item), flush=True)
                if done or now >= end:
                    return
                offset = f.tell()
                heartbeat = now+30
            time.sleep(3 if i else 1)


def main():
    os.umask(0o077)
    action, label, stamp, run, index, arg = sys.argv[1:]
    value, i = int(arg), int(index)
    owned(BASE)
    require(os.getuid() != 0 and Path.cwd() == BASE and re.fullmatch('r[0-9a-f]{16}',run)
            and 0 <= i <= 16 and (BASE/'.deployment').read_text().strip() == label
            and (BASE/'.release').read_text().strip() == stamp, 'deployment or role mismatch')
    home = BASE/'channels'/run
    if action == 'watch':
        watch(home,run,i,value)
    else:
        require(600 < value <= 100000, 'invalid role timeout')
        if action == 'login':
            idle_login(value)
        else:
            require(action == 'start', 'unknown SSH channel operation')
            launch(home,run,i,value)


if __name__ == '__main__':
    main()
