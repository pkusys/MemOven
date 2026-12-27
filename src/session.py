"""One fresh Kafka and worker session per attempt. The coordinator runs locally."""
import json
from pathlib import PurePosixPath
import queue
import re
import secrets
import shutil
import subprocess as sp
import tarfile
import threading
import time

import channel
import observer
from cluster import parallel
from dataset import ROOT, PRESETS, directory, read, save, require, sha
from download import fetch
from experiment import selection, WORKER_SLACK, SETUP

RUN = re.compile('r[0-9a-f]{16}')


def persist(where, state):
    tmp = where/'attempt.tmp'
    save(tmp, state)
    tmp.replace(where/'attempt.json')


def check_attempt(cluster, folder):
    state = read(folder/'attempt.json')
    run = state['run']
    require(RUN.fullmatch(run) and run == folder.name and state['deployment'] == cluster.label
            and state['plan']['workers'] == cluster.n and state['nodes'] == cluster.nodes,
            'select the original deployment, recorded topology and worker count')
    return state


def cleanup(cluster, folder, stop=False, remove=False):
    """Names are derived from the run record. Never stop units by process name."""
    state = check_attempt(cluster, folder)
    run = state['run']
    require(not remove or state.get('collected'), 'collect this attempt before removing it')
    def one(i):
        scopes = channel.unit(run,i)+' '+channel.role_unit(run,i)
        cmd = ('systemctl --user show -p Version >/dev/null; '
               f'for scope in {scopes}; do if systemctl --user is-active --quiet "$scope"; then '
               + ('systemctl --user stop "$scope"; ' if stop else 'echo "scope still active" >&2; exit 1; ')
               + 'fi; done; '
                 'exec 9>>deployment.lock; flock -w 30 9 || { echo "Deployment busy" >&2; exit 1; }; '
               + f'for d in runs channels; do test ! -L "$d"; test ! -L "$d/{run}"; '
                 f'if test -e "$d/{run}"; then test -d "$d/{run}"; test -O "$d/{run}"; fi; done; ')
        if not i:
            cmd += (f'if test -f runs/{run}/broker/instance.json; then '
                    f'PYTHONPATH=src python3 -BS -c \'import broker; broker.manage("runs/{run}/broker","stop")\'; fi; ')
        cmd += f'for scope in {scopes}; do if systemctl --user is-active --quiet "$scope"; then exit 1; fi; done; '
        if remove:
            cmd += (f'for d in runs channels; do if test -d "$d/{run}"; then '
                    f'rm -r --one-file-system -- "$d/{run}"; fi; done')
        # Stopping this exact scope and removing this exact directory are idempotent.
        for attempt in range(3):
            try:
                cluster.request(i, cmd, timeout=180)
                break
            except RuntimeError as exc:
                if attempt == 2 or 'exited 255.' not in str(exc):
                    raise
                print(f'Retry cleanup at node {i} after SSH transport error', flush=True)
                time.sleep(2**attempt)
    parallel(cluster.indices, one)


def receive_logs(cluster, folder, run, extra=False):
    """Collect an allowlist. Never retrieve the Kafka tree or role key directories."""
    state = check_attempt(cluster,folder)
    require(run == state['run'] and state.get('stopped'), 'stop this exact run before log collection')
    def one(i):
        sub = f'work{i}' if i else 'output'
        names = ('audit.json scope.log memory.csv' if i else
                 'controller.log policy.cfg responses.csv commands.csv events.csv run.json nodes.json config/*.csv config/*.json acks-*.json')
        if extra:
            names += (' runtime.jsonl worker.jsonl helper.log daemon.log' if i else
                      ' plans.csv stream.csv ledger.csv baselines.csv decisions.csv'
                      ' quotas.csv dp.csv predictions.csv shadow.csv bridge-*.jsonl denial.csv')
        files = ' '.join(f'{sub}/'+s for s in names.split())
        cmd = (f'test ! -L runs; test ! -L runs/{run}; test -d runs/{run} || exit 0; '
               f'test -O runs/{run}; cd runs/{run}; '
               'shopt -s nullglob; files=(); '
               f'for f in resources.json {files}; do if [[ -f "$f" && ! -L "$f" ]]; then files+=("$f"); fi; done; '
               'if ((${#files[@]})); then tar czf - -- "${files[@]}"; fi')
        dest = folder/(f'worker{i}' if i else 'controller')
        dest.mkdir(exist_ok=True)
        require(not dest.is_symlink(), 'unexpected target link')
        tmp = dest/'transfer.part'
        require(not tmp.is_symlink(), 'unexpected transfer link')
        try:
            if i == 0:
                with tmp.open('wb') as out:
                    fetch(cluster, cmd, out, run=run)
            for attempt in range(3 if i else 0):
                with tmp.open('wb') as out:
                    try:
                        result = sp.run(cluster.command(i, cmd), stdin=sp.DEVNULL, stdout=out,
                                        stderr=sp.PIPE, timeout=24*3600)
                    except sp.TimeoutExpired:
                        raise RuntimeError(f'collection timed out at node {i}') from None
                if not result.returncode:
                    break
                message = (f'collection at node {i} exited {result.returncode} after '
                           f'{tmp.stat().st_size} bytes. '+cluster.safe_error(result.stderr))
                require(attempt < 2 and result.returncode == 255, message)
                print(f'Retrying SSH log transfer. {message}',flush=True)
                time.sleep(2**attempt)
            seen = set()
            if tmp.stat().st_size:
                with tarfile.open(tmp, 'r|gz') as tar:
                    for item in tar:
                        p = dest/item.name
                        rel = PurePosixPath(item.name)
                        require(item.isfile() and not rel.is_absolute() and '..' not in rel.parts
                                and str(rel) == item.name and item.name not in seen
                                and any(rel.match(pattern) and len(rel.parts)==len(PurePosixPath(pattern).parts)
                                        for pattern in ['resources.json',*files.split()])
                                and p.resolve().is_relative_to(dest.resolve()) and not p.is_symlink(),
                                'unexpected log member')
                        seen.add(item.name)
                        p.parent.mkdir(exist_ok=True, parents=True)
                        with tar.extractfile(item) as src, p.open('wb') as out:
                            shutil.copyfileobj(src, out, 1 << 20)
                        require(p.stat().st_size == item.size, 'incomplete file '+item.name)
            if state.get('drained'):
                required = {'resources.json'}
                if i:
                    required.update(f'{sub}/{n}' for n in ('audit.json', 'scope.log', 'memory.csv'))
                else:
                    required.update('output/'+n for n in
                                    ('controller.log', 'policy.cfg', 'responses.csv', 'commands.csv', 'events.csv', 'run.json', 'nodes.json',
                                     'config/config.json', 'config/azure.csv', 'config/r1.csv'))
                    required.update(f'output/acks-{j}.json' for j in range(1, cluster.n+1))
                require(required <= seen, f'missing collected files at node {i}: {sorted(required-seen)}')
            return {str((dest / n).relative_to(folder)):sha(dest / n) for n in sorted(seen)}
        finally:
            tmp.unlink(missing_ok=True)
    receipts = parallel(cluster.indices, one)
    save(folder/'files.json', {k:v for r in receipts for k,v in r.items()})


class Session:
    def __init__(self, cluster, folder, state):
        self.cluster, self.folder, self.state = cluster, folder, state
        self.run = state['run']
        self.messages = queue.Queue()
        self.processes = {}
        self.threads = []
        self.start = time.monotonic()
        self.log = folder/'progress.log'
        self.observer = observer.Observer(cluster,folder,self.run,state['plan']['replay_s'],self.messages)

    def note(self, msg):
        print(msg, flush=True)
        with self.log.open('a') as f:
            print(f'{time.monotonic()-self.start:.3f}', msg, file=f)

    def send(self, i, value):
        f = self.processes[i].stdin
        f.write(json.dumps(value).encode()+b'\n')
        f.flush()

    def connect(self, i, request):
        cmd = observer.command(self.cluster,self.run,i,'start',self.observer.limit)
        with (self.folder/f'node{i}.log').open('wb') as err:
            proc = sp.Popen(cmd,stdin=sp.PIPE,stdout=sp.PIPE,stderr=err)
        self.processes[i] = proc
        reader = threading.Thread(target=self.observer.reader,args=(i,proc),daemon=True)
        reader.start()
        self.threads.append(reader)
        self.send(i, request)

    def get(self, deadline):
        try:
            i, event = self.messages.get(timeout=max(0, deadline-time.monotonic()))
        except queue.Empty:
            raise TimeoutError('session deadline reached. Check progress.log and node logs.') from None
        if isinstance(event, int) and event != 0:
            raise RuntimeError(f'node {i} exited {event}. See node{i}.log and controller/output/controller.log.')
        return i, event

    def exchange(self):
        self.observer.start()
        plan = self.state['plan']
        name = plan['config']
        custom = {} if name in PRESETS else {
            f: (directory(name)/f).read_text() for f in ('config.json', 'azure.csv', 'r1.csv')}
        payload = dict(plan=plan, nodes=self.cluster.nodes, diagnostics=self.state['diagnostics'])
        deadline = self.start+SETUP
        for i in self.cluster.indices:
            self.connect(i, payload if i else dict(payload, custom=custom))
        csr = {}
        while len(csr) < self.cluster.n:
            i, event = self.get(deadline)
            require(i and isinstance(event, str) and event.startswith('CSR ') and f'worker{i}' not in csr,
                    f'unexpected handshake from node {i}')
            csr[f'worker{i}'] = json.loads(event[4:])
        self.send(0, csr)
        i, event = self.get(deadline)
        require(not i and isinstance(event, str) and event.startswith('BUNDLES '), 'missing broker confirmation')
        bundles = json.loads(event[8:])
        self.note(f'KAFKA_READY {self.run} topics={2*self.cluster.n}')
        for i in self.cluster.workers:
            self.send(i, dict(client=bundles['client'], ca=bundles['ca'], certificate=bundles['certificates'][i-1]))
        ready = set()
        while len(ready) < self.cluster.n:
            i, event = self.get(deadline)
            require(i and i not in ready and event == f'MEMOVEN_READY {self.run} {i}',
                    f'expected readiness from worker {i}')
            self.note(event)
            ready.add(i)
        self.send(0, dict(ready=len(ready)))
        self.note(f'REPLAY {plan["case"]} warm-up={plan["warmup_s"]}s measured={plan["measured_s"]}s')
        deadline = time.monotonic()+plan['replay_s']+WORKER_SLACK
        drained, exited = set(), set()
        while len(exited) < self.cluster.n + 1:
            i, event = self.get(deadline)
            if i == 0 and isinstance(event, str) and re.fullmatch(rf'RUNNING {self.run} [0-9]+', event):
                self.note(event+' s')
                continue
            if event == 0:
                require(i in drained, f'node {i} exited before drain')
                exited.add(i)
            else:
                expected = f'MEMOVEN_DRAINED {self.run} {i}' if i else f'DRAINED {self.run}'
                require(i not in drained and event == expected, f'unexpected shutdown from node {i}')
                self.note(event)
                drained.add(i)

    def close(self, failed):
        for p in self.processes.values():
            try:
                p.stdin.close()
            except OSError:
                pass
        try:
            cleanup(self.cluster, self.folder, stop=failed)
        finally:
            self.observer.close()
            for p in self.processes.values():
                if p.poll() is None:
                    p.terminate()
                try:
                    p.wait(timeout=10)
                except sp.TimeoutExpired:
                    p.kill()
                    p.wait()
            end = time.monotonic()+10
            for t in self.threads:
                t.join(timeout=max(0,end-time.monotonic()))
            for p in self.folder.glob('node*.log'):
                p.write_text(self.cluster.safe_error(p.read_bytes())+'\n')


def recover(cluster, folder, *, stop):
    """Stop an interrupted attempt, or recover an already drained one. Never replay."""
    state = check_attempt(cluster,folder)
    run = state['run']
    if not stop:
        require(state.get('drained') and state['status'] != 'complete',
                'recover needs a complete drain receipt and unfinished collection or verification')
        require(cluster.stamp == state['release'], 'use the original release for recovery')
    if not state.get('cleaned'):
        cleanup(cluster,folder,stop=stop)
        state['stopped'] = True
        persist(folder,state)
        if not state.get('collected'):
            receive_logs(cluster,folder,run,state['diagnostics'])
            state['collected'] = True
            persist(folder,state)
        cleanup(cluster,folder,remove=True)
        state['cleaned'] = True
    if state['status'] == 'opening':
        state['status'] = 'interrupted'
    persist(folder,state)
    if stop:
        print('CLEANED',run)
        return
    from metrics import verify
    try:
        summary = verify(folder,state)
    except Exception:
        state.update(audit_failed=True,status='failed')
        persist(folder,state)
        raise
    save(folder/'summary.json',summary)
    state.update(recovered_ns=time.time_ns(),status='complete',audit_failed=False)
    state.setdefault('finished_ns',state['recovered_ns'])
    persist(folder,state)
    print('RECOVERED',run,'VERIFIED',state['plan']['case'],'measured',summary['measured'])


def launch(cluster, name, case, seconds, diagnostics=False, original=None, results=None):
    _, _, plan = selection(name, case, seconds, cluster.n)
    if original:
        require(plan == original['plan'] and cluster.stamp == original['release']
                and original['nodes'] == cluster.nodes, 'original release, inputs or topology changed')
    binaries = cluster.check_binaries()
    if original:
        require(binaries == original['binaries'], 'original deployed binaries changed')
    run = 'r'+secrets.token_hex(8)
    folder = (results or ROOT/'results')/run
    need = (2+plan['replay_s']/86400*(220 if diagnostics else 32))*(1 << 30)
    folder.parent.mkdir(parents=True, exist_ok=True)
    require(shutil.disk_usage(folder.parent).free >= need, 'insufficient local space for collection')
    folder.mkdir(mode=0o700)
    state = dict(run=run, plan=plan, status='opening', diagnostics=diagnostics, release=cluster.stamp, binaries=binaries,
                 deployment=cluster.label, nodes=cluster.nodes, started_ns=time.time_ns(),
                 retry_of=original['run'] if original else None)
    persist(folder, state)
    session = Session(cluster, folder, state)
    session.note(f'ATTEMPT {folder}')
    try:
        failed = True
        try:
            session.exchange()
            state['drained'] = True
            failed = False
            persist(folder,state)
        finally:
            session.close(failed)
            state.update(stopped=True)
            persist(folder, state)
            receive_logs(cluster, folder, run, diagnostics)
            state.update(collected=True)
            persist(folder, state)
            cleanup(cluster, folder, remove=True)
            state.update(cleaned=True)
            persist(folder,state)
        from metrics import verify
        try:
            summary = verify(folder, state)
        except Exception:
            state['audit_failed'] = True
            raise
        save(folder/'summary.json', summary)
        state.update(status='complete')
        session.note(f'VERIFIED {case} requests={plan["requests"]} measured={plan["measured"]} '
                     f'carry={plan["carry"]} output={folder}')
    except BaseException as exc:
        state.update(status='failed', error=str(exc))
        session.note(f'FAILED {run} {exc}')
        raise
    finally:
        state.update(finished_ns=time.time_ns())
        persist(folder, state)
    return folder
