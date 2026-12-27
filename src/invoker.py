"""One Python execution domain per Kafka worker. No network or journal ownership here."""
from dataclasses import dataclass
import filecmp
import json
import os
from pathlib import Path
import select
import socket
import subprocess
import threading
import time


def check(ok, why):
    if not ok:
        raise RuntimeError(why)


def micros():
    return time.monotonic_ns() // 1000

@dataclass(frozen=True)
class Command:
    seq: int
    op: str
    id: int
    rid: int
    f: int
    kind: int
    group: int
    base: int
    lang: int
    data: int
    scratch: int
    scale: int
    key: int
    reserved: int  # msg-proto requires a zero word here
    bare_bytes: int
    runtime_bytes: int
    prewarm_bytes: int
    keep_bytes: int
    fixed_bytes: int
    per_item: int
    reserved_bytes: int

    @property
    def spec(self):
        return self.bare_bytes,self.runtime_bytes,self.prewarm_bytes,self.keep_bytes,self.fixed_bytes,self.per_item

    @property
    def execution(self):
        return self.keep_bytes+self.fixed_bytes+self.per_item*self.scale

    @property
    def shape(self):
        return self.f, self.kind, self.group, self.base, self.lang, self.data, self.scratch

    @classmethod
    def parse(cls, line):
        fields = line.split(' ')
        check(0 < len(line) <= 512 and len(fields) == 21 and line.isascii()
              and all(x.isdecimal() and len(x) <= 20 for x in fields[:1]+fields[2:]),
              'malformed command')
        c = cls(int(fields[0]), fields[1], *map(int, fields[2:]))
        check(len(c.op) == 1 and c.op in 'CIBLRDK' and 0 < c.seq < 2**63 and
              0 < c.id < 2**63 and c.rid < 2**31 and c.f < 2**31-1 and c.kind <= 8 and
              c.group < 2**31-61 and max(c.base, c.lang, c.data, c.scratch) <= 1024
              and c.data > 0 and 0 < c.scale <= 20000 and c.key < 2**64, 'command range')
        check(c.reserved==0 and 0<c.bare_bytes<c.runtime_bytes<c.prewarm_bytes<c.keep_bytes<=32000000000
              and c.fixed_bytes>=0 and 0<c.per_item and c.execution<2**63 and c.reserved_bytes>0,
              'nominal specification')
        check(c.rid or (c.scale==1 and c.key==0),'invalid non-request parameters')
        if c.op in 'IR':
            check(c.rid, 'missing request')
        elif c.op != 'C':
            check(not c.rid, 'unexpected request')
        return c

    def message(self, during, after):
        op = 'I' if self.op == 'C' else self.op
        return ' '.join(map(str, (op, *self.shape, self.scale, self.key, self.reserved, during, after)))


def readline(fd, seconds):
    # file descriptors from subprocess pipes and sockets may exceed FD_SETSIZE.
    poll = select.poll()
    poll.register(fd, select.POLLIN)
    end = time.monotonic() + seconds
    buf = bytearray()
    while len(buf) < 512:
        left = end-time.monotonic()
        check(left > 0 and poll.poll(int(left*1000)+1), 'guest or adapter timeout')
        block = os.read(fd, 512)
        check(block, 'unexpected guest or adapter EOF')
        buf.extend(block)
        if b'\n' in block:
            check(len(buf) <= 512 and buf.count(b'\n') == 1 and buf.endswith(b'\n'),
                  'invalid response framing')
            return buf[:-1].decode('ascii')
    raise RuntimeError('oversize guest reply')


class Instance:
    def __init__(self):
        self.busy = False
        self.charge = self.pending = self.pid = 0
        self.nominal = 0
        self.state = 'absent'
        self.spec = None
        self.layer = 'absent'
        self.shape = self.conn = None

    def transition(self, c):
        check(not self.busy, 'concurrent use')
        check(not self.pending or (c.op == 'R' and c.rid == self.pending),
              'unserved initialization')
        base = 16+c.base
        lang = base+c.lang
        if c.op == 'C':
            check(self.layer == 'absent', 'instance already exists')
            return 'ready', lang+c.data+(c.scratch if c.rid else 0)
        check(self.layer != 'absent', 'unknown instance')
        if c.op == 'I':
            check(self.layer == 'bare' or (self.layer == 'language'
                  and self.shape[2] == c.group), 'incompatible partial restore')
            return 'ready', lang+c.data+c.scratch
        check(self.shape == c.shape, 'wrong logical function or profile')
        if c.op == 'R':
            check(self.layer == 'ready', 'unready guest')
            return 'ready', lang+c.data+c.scratch
        if c.op == 'L':
            check(self.layer == 'ready', 'invalid language downgrade')
            return 'language', lang
        if c.op == 'B':
            check(self.layer == 'language', 'invalid base downgrade')
            return 'bare', base
        if c.op == 'D':
            return 'absent', 0
        return self.layer, self.charge  # K is read-only.

    def nominal_transition(self,c):
        if c.op not in 'CI':
            check(self.spec==c.spec,'nominal shape changed')
        if c.op=='I':
            check(self.spec[0]==c.bare_bytes and
                  (self.layer=='bare' or self.spec[1]==c.runtime_bytes),'incompatible RC layers')
        if c.op in 'CI':
            state = 'pending' if c.rid else 'P'
            pending = c.execution if c.rid else c.prewarm_bytes
            during = after = c.prewarm_bytes
            allocation = c.prewarm_bytes
        elif c.op=='R':
            check(self.state in ('P','K','pending'),'bad running source')
            if self.pending:check(self.nominal==c.execution,'wrong execution reservation')
            state,pending,during,after,allocation = 'K',c.keep_bytes,c.execution,c.keep_bytes,c.execution
        elif c.op=='D':
            state,pending,during,after,allocation = 'absent',0,self.nominal,0,self.nominal
        elif c.op=='L':
            state,pending,during,after,allocation = 'runtime',c.runtime_bytes,self.nominal,c.runtime_bytes,self.nominal
        elif c.op=='B':
            state,pending,during,after,allocation = 'base',c.bare_bytes,self.nominal,c.bare_bytes,self.nominal
        else:
            check(c.op=='K' and self.state in ('P','K','base','runtime'),'unexpected retain')
            state,pending,during,after,allocation = self.state,self.nominal,self.nominal,self.nominal,self.nominal
        reserve = max(self.nominal,pending,allocation)
        check(c.reserved_bytes==reserve,'worker and controller reservation differ')
        return state,pending,reserve,during,after

    def write(self, text):
        data = (text+'\n').encode('ascii')
        self.conn.sendall(data)

    def start(self, runtime, c):
        self.conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.conn.settimeout(10)
        self.conn.connect('/run/memoven-helper.sock')
        self.fd = self.conn.fileno()
        self.write(f'{c.id} {c.seq} {c.rid}')
        self.pid, created, task, started, boot = map(int, readline(self.fd, 90).split())
        check(self.pid > 1 and 0 < created <= task <= started <= boot, 'bad container evidence')
        return created, task, started, boot

    def delete(self, c):
        self.write(f'STOP {c.seq}')
        check(readline(self.fd, 75) == 'REAPED', 'missing delete evidence')
        self.conn.close()
        self.conn = None

    def abort(self):
        if self.conn is not None:
            self.conn.close()  # causes adapter to kill, wait and delete
            self.conn = None


class Runtime:
    def __init__(self, root: Path, worker: int, guest: Path, helper: Path,
                 capacity: int, nominal: int):
        check(1 <= worker <= 16
              and 0 < capacity <= 30517, 'invalid worker settings')
        check(nominal in (28*10**9,30*10**9,32*10**9),'invalid nominal worker capacity')
        self.nominal_limit=nominal
        self.nominal_used=self.nominal_peak=self.peak_reserved=0
        self.phase={}
        self.epoch = micros()
        self.root, self.worker, self.mode = Path(root).resolve(), worker, 'containerd'
        self.guest, self.capacity = Path(guest).resolve(strict=True), capacity
        self.root.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.live = {}
        self.used = self.peak = 0
        self.helper = self.sampler = self.scope = self.helper_log = None
        self.failed = self.closed = False
        self.done = threading.Event()
        self.mask = os.sched_getaffinity(0)
        self.prep = self.mask
        self.memlog = (self.root/'memory.csv').open('x',buffering=65536)
        self.memlog.write('seq,id,pid,f,kind,op,batch,phase,cap,peak,post,post_cap,post_peak,vm_size,worker_bytes\n')
        self.log = (self.root/'runtime.jsonl').open('x', buffering=1)
        try:
            self._containerd(Path(helper).resolve(strict=True))
            self.record('READY', nominal_bytes=nominal,capacity_mib=capacity, cpus=sorted(self.mask),
                        prep=sorted(self.prep), guest=str(self.guest))
        except BaseException:
            self.failed = True
            self.close()
            raise

    def _containerd(self, helper):
        check(self.capacity == 30517 and os.environ.get('OVEN_ISOLATED_DAEMON') == '1'
              and filecmp.cmp(self.root/'rootfs/guest', self.guest, shallow=False), 'invalid isolated daemon')
        current = Path('/proc/self/cgroup').read_text().strip()
        ns = os.environ['MEMOVEN_NS']
        check(ns.endswith(f'-w{self.worker}') and current.startswith('0::/user.slice/') and
              current.endswith(f'/{ns}.scope/oven-runtime'), 'wrong scope')
        self.scope = Path('/sys/fs/cgroup'+current[3:]).parent
        check(int((self.scope/'memory.max').read_text()) == self.capacity << 20,
              'scope limit mismatch')
        cores = {}
        for cpu in sorted(self.mask):
            key = Path(f'/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list').read_text()
            cores.setdefault(key, set()).add(cpu)
        check(len(cores) == 8 and len(self.mask) in (8, 16)
              and all(len(v)*8 == len(self.mask) for v in cores.values()), 'need 8 physical cores')
        self.prep = set.union(*list(cores.values())[:2])
        self.helper_log = (self.root/'helper.log').open('xb')
        self.helper = subprocess.Popen([helper], env=dict(os.environ, MEMOVEN_EPOCH=str(self.epoch)),
                                       cwd=self.root, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                       stderr=self.helper_log, bufsize=0)
        check(readline(self.helper.stdout.fileno(), 15) == 'READY', 'adapter startup failed')
        self.sample()
        self.sampler = threading.Thread(target=self._sample_loop)
        self.sampler.start()

    def us(self):
        return micros()-self.epoch

    def record(self, event, **fields):
        with self.lock:
            print(json.dumps(dict(us=self.us(), worker=self.worker, mode=self.mode, event=event,
                                  **fields), separators=(',', ':')), file=self.log)

    def memory(self):
        value = int((self.scope/'memory.current').read_text())
        check(0 <= value <= self.capacity << 20, 'worker hard limit exceeded')
        with self.lock:
            self.peak = max(self.peak, value)
        return value

    def sample(self):
        def stats(file):
            return {key: int(value) for key, value in
                    (line.split() for line in (self.scope/file).read_text().splitlines())}
        events = stats('memory.events')
        self.record('SAMPLE', memory=self.memory(), events=events, cpu=stats('cpu.stat'),
                    pids=int((self.scope/'pids.current').read_text()))
        check(events['oom'] == events['oom_kill'] == events.get('oom_group_kill', 0) == 0,
              'worker OOM')

    def _sample_loop(self):
        try:
            while not self.done.wait(.1):
                self.sample()
        except BaseException as exc:
            self.failed = True
            self.record('SAMPLE_FAILURE', error=repr(exc))

    def _verify(self, box, mask):
        check(self.helper.poll() is None, 'adapter exited')
        group = Path(f'/proc/{box.pid}/cgroup').read_text().strip()
        state = next(line.split()[1] for line in Path(f'/proc/{box.pid}/status')
                     .read_text().splitlines() if line.startswith('State:'))
        check(state not in ('Z', 'X'), 'guest has exited')
        check(group == '0::'+str(self.scope)[len('/sys/fs/cgroup'):]+'/'+box.name and
              (self.scope/box.name/'cpu.max').read_text().split() == ['5000', '10000'],
              'guest cgroup or quota changed')
        check(os.sched_getaffinity(box.pid) == mask, 'unexpected guest affinity')

    def _phase(self,box,c,before,during,after,peak,post):
        rss = {k: int(v.split()[0])*1024 for k, v in
               (line.split(':', 1) for line in Path(f'/proc/{box.pid}/status').read_text().splitlines()
                if ':' in line) if k in ('VmRSS','VmHWM','VmSize')}
        # The guest resets VmHWM before an operation and again immediately
        # before changing to the idle state. Verify both disjoint periods.
        state = 'P' if post=='pending' else post
        actual = max(rss['VmRSS'],rss['VmHWM'])
        check(0<peak<=during and 0<actual<=after and rss['VmSize']<=after,'phase memory exceeded')
        with self.lock:
            for stage,lim,high in [(before,during,peak),(state,after,actual)]:
                tag=(c.f,stage,c.scale if stage=='R' else 0)
                q=self.phase.setdefault(tag,[0,0,lim])
                check(q[2]==lim,'inconsistent stage budget')
                q[0]+=1;q[1]=max(q[1],high)
            print(c.seq,c.id,box.pid,c.f,c.kind,c.op,c.scale,before,during,peak,state,after,
                  actual,rss['VmSize'],self.nominal_used,file=self.memlog,sep=',')
        self.record('RSS',pid=box.pid,seq=c.seq,bytes=rss)
    def _perform(self, box, c, during, after, post):
        stages = (0, 0, 0, 0)
        if c.op == 'C':
            stages = box.start(self, c)
            if self.scope:
                box.name = Path(Path(f'/proc/{box.pid}/cgroup').read_text().strip()).name
                check(box.name in (f'm{c.id:08x}', f'm{c.id:08x}-a2'), 'wrong task')
            self.record('BOOT', id=c.id, seq=c.seq, pid=box.pid, stages=stages)
        self._verify(box, self.mask)
        if c.op == 'D':
            self.record('QUIT', seq=c.seq, id=c.id, pid=box.pid)
            box.delete(c)
            self.record('REAP', seq=c.seq, id=c.id, pid=box.pid)
            return stages, 0, 0, 0
        if c.op == 'K':
            return stages, 0, 0, 0
        background = self.scope and c.op == 'C' and not c.rid
        if background:
            os.sched_setaffinity(box.pid, self.prep)
            self._verify(box, self.prep)
            self.record('INIT_MASK', pid=box.pid, seq=c.seq, cpus=sorted(self.prep))
        msg = c.message(during,after)
        box.write(msg)
        op, value, elapsed, cpu, peak = readline(box.fd, 65).split()
        check(op == msg[0], 'unexpected guest reply')
        value, elapsed, cpu = int(value), int(elapsed), int(cpu)
        check(0 <= value < 2**64 and min(elapsed, cpu) >= 0, 'invalid guest counters')
        if background:
            os.sched_setaffinity(box.pid, self.mask)
            self.record('RESTORE_MASK', pid=box.pid, seq=c.seq, cpus=sorted(self.mask))
        self._verify(box, self.mask)
        before='P' if c.op in 'CI' else ('R' if c.op=='R' else box.state)
        self._phase(box,c,before,during,after,int(peak),post)
        return stages, value, elapsed, cpu

    def execute(self, line: str) -> str:
        begin = self.us()
        c = Command.parse(line)
        with self.lock:
            check(not self.closed and not self.failed, 'worker unavailable')
            box = self.live.get(c.id) or Instance()
            layer, charge = box.transition(c)
            state,target,provision,during,after = box.nominal_transition(c)
            check(self.nominal_used+provision-box.nominal<=self.nominal_limit,'nominal worker admission')
            self.nominal_used+=provision-box.nominal
            self.nominal_peak=max(self.nominal_peak,self.nominal_used)
            reserved = max(box.charge, charge)
            check(self.used+reserved-box.charge <= self.capacity, 'worker admission limit')
            self.used += reserved-box.charge
            self.peak_reserved=max(self.peak_reserved,self.used)
            box.busy = True
            self.live[c.id] = box
            self.record('START', seq=c.seq, id=c.id, op=c.op, rid=c.rid, nominal_bytes=self.nominal_used, reserved_mib=self.used)
        try:
            stages, value, elapsed, cpu = self._perform(box,c,during,after,state)
            memory = self.memory()
            with self.lock:
                check(not self.failed and (not stages[0] or begin <= stages[0] <= stages[3] <= self.us()),
                      'invalid worker health or timestamps')
                reply = ' '.join(map(str, (c.seq, c.op, c.id, c.rid, 0, box.pid, begin, *stages,
                                          self.us(), elapsed, cpu, value, memory)))
                self.record('ACK', line=reply, layer=layer, id=c.id, seq=c.seq)
                self.used += charge-reserved
                self.nominal_used+=target-provision
                check(self.nominal_used>=0,'negative nominal usage')
                box.nominal,box.state,box.spec=target,state,c.spec
                box.busy = False
                box.shape, box.layer, box.charge = c.shape, layer, charge
                box.pending = c.rid if c.op in 'CI' else 0
                if c.op == 'D':
                    del self.live[c.id]
                return reply
        except BaseException as exc:
            self.failed = True
            self.record('ERROR', seq=c.seq, id=c.id, error=repr(exc))
            raise

    def drain(self):
        self.close()
        check(not self.live and not self.used and not self.nominal_used and not self.failed, 'incomplete drain')

    def close(self):
        # Called after executor shutdown. An abort is never a successful drain.
        if self.closed:
            return
        self.closed = True
        errors = []
        outstanding = len(self.live)
        for box in self.live.values():
            try:
                box.abort()
            except Exception as exc:
                errors.append(repr(exc))
        if self.helper:
            self.helper.stdin.close()
            try:
                code = self.helper.wait(timeout=100)
                check(code == 0, f'adapter status {code}')
            except Exception as exc:
                self.helper.kill()
                self.helper.wait()
                errors.append(repr(exc))
            self.helper.stdout.close()
        if self.helper_log:
            self.helper_log.close()
        self.done.set()
        if self.sampler:
            self.sampler.join()
            try:
                self.sample()
            except Exception as exc:
                errors.append(repr(exc))
        if errors:
            self.failed = True
        self.record('FINISH', count=outstanding, reserved_mib=self.used, peak_bytes=self.peak,
                    ok=not (outstanding or self.used or errors or self.failed), errors=errors)
        self.memlog.close()
        self.log.close()
        check(not errors, f'worker cleanup failed {errors}')
