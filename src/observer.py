"""Client-side channel handling. Never resend a role or a handshake on disconnect."""
import json
import os
import select
import subprocess as sp
import threading
import time

from channel import unit, valid
from dataset import require
from experiment import WORKER_SLACK, SETUP


def command(cluster, run, i, action, value):
    args = f'python3 -BS src/channel.py {action} {cluster.label} {cluster.stamp} {run} {i} {value}'
    if action == 'start':
        args = (f'systemd-run --user --scope --quiet --collect --unit={unit(run,i)} '
                f'-p RuntimeMaxSec={value} '+args)
    cmd = cluster.command(i,'exec '+args)
    # The backup login and the observer must not share a TCP session.
    return [cmd[0],'-oControlPath=none','-oControlMaster=no','-oConnectTimeout=12',
            '-oConnectionAttempts=1','-oServerAliveInterval=10','-oServerAliveCountMax=5',*cmd[1:]]


def finish(proc):
    if proc.stdin:
        try:
            proc.stdin.close()
        except OSError:
            pass
    try:
        proc.wait(timeout=2)
    except sp.TimeoutExpired:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except sp.TimeoutExpired:
            proc.kill()
            proc.wait()
    proc.stdout.close()


def decode(packet, run, i, offset):
    item = json.loads(packet)
    require((item['run'],item['role'],item['offset']) == (run,i,offset), 'wrong status channel or offset')
    text = item['data']
    require(text.isascii() and (not text or text.endswith('\n')), 'truncated status line')
    lines = text.splitlines(keepends=True)
    require(all(valid(line,run,i) for line in lines), 'unexpected replay status')
    offset += len(text)
    if 'exit' in item:
        require(item['size'] == offset and type(item['exit']) is int, 'incomplete exit receipt')
    return [line.rstrip('\n') for line in lines], offset, item.get('exit'), item.get('error')


class Observer:
    def __init__(self, cluster, folder, run, seconds, events):
        self.cluster, self.folder, self.run = cluster, folder, run
        self.events = events
        self.closing = threading.Event()
        self.ready = [threading.Event() for i in cluster.indices]
        self.limit = seconds+WORKER_SLACK+600
        self.login_limit = self.limit+SETUP
        self.login_threads = []

    def login(self, i):
        end = time.monotonic()+self.login_limit
        while not self.closing.is_set() and time.monotonic() < end:
            try:
                cmd = command(self.cluster,self.run,i,'login',self.login_limit)
                proc = sp.Popen(cmd,stdin=sp.PIPE,stdout=sp.PIPE,stderr=sp.DEVNULL)
                try:
                    while not self.closing.is_set() and time.monotonic() < end:
                        proc.stdin.write(b'PING\n')
                        proc.stdin.flush()
                        if not select.select([proc.stdout],[],[],28)[0] or proc.stdout.readline()!=b'ALIVE\n':
                            break
                        self.ready[i].set()
                        self.closing.wait(20)
                finally:
                    self.ready[i].clear()
                    finish(proc)
            except OSError:
                self.ready[i].clear()
            self.closing.wait(2)

    def start(self):
        for i in self.cluster.indices:
            t = threading.Thread(target=self.login,args=(i,),daemon=True)
            t.start()
            self.login_threads.append(t)
        end = time.monotonic()+100
        while not all(flag.is_set() for flag in self.ready):
            if time.monotonic() >= end:
                missing = [str(i) for i,f in enumerate(self.ready) if not f.is_set()]
                raise RuntimeError('SSH login check failed at nodes '+', '.join(missing))
            self.closing.wait(.25)

    def close(self):
        self.closing.set()
        end = time.monotonic()+35
        for t in self.login_threads:
            t.join(max(0,end-time.monotonic()))

    def note(self,i,message):
        with (self.folder/f'node{i}.log').open('a') as f:
            print(message,file=f)

    def watch(self,i):
        offset = failures = 0
        while not self.closing.is_set() and failures < 20:
            cmd = command(self.cluster,self.run,i,'watch',offset)
            proc = sp.Popen(cmd, stdin=sp.DEVNULL, stdout=sp.PIPE, stderr=sp.DEVNULL)
            seen = False
            try:
                buf = b''
                last = time.monotonic()
                while not self.closing.is_set():
                    if not select.select([proc.stdout],[],[],2)[0]:
                        if time.monotonic()-last >= 72:
                            break
                        continue
                    data = os.read(proc.stdout.fileno(),65536)
                    if not data:
                        break
                    last = time.monotonic()
                    buf += data
                    while b'\n' in buf:
                        packet, buf = buf.split(b'\n',1)
                        lines, offset, code, error = decode(packet,self.run,i,offset)
                        for line in lines:
                            self.events.put((i,line))
                        seen, failures = True, 0
                        if code is not None:
                            if error:
                                self.note(i,self.cluster.safe_error(error))
                            return code
            finally:
                finish(proc)
            if proc.returncode or not seen:
                failures += 1
                self.note(i,f'Reopening read-only status at byte {offset} after SSH exit {proc.returncode}')
                self.closing.wait(min(failures+1,8))
        return 255

    def reader(self,i,proc):
        """The marker terminates one-time input before the first observation."""
        rc = 1
        try:
            mark = f'ATTACHED {self.run} {i}\n'.encode()
            for line in proc.stdout:
                if line == mark:
                    finish(proc)
                    rc = self.watch(i)
                    break
                self.events.put((i,line.decode(errors='replace').strip()))
            else:
                rc = proc.wait() or 1
        except Exception as exc:
            self.note(i,f'Channel error {type(exc).__name__}')
        finally:
            self.events.put((i,rc))
