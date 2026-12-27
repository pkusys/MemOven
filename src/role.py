"""One endpoint of the SSH coordinator. Private keys stay on the generating host."""
import argparse
import datetime
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time
import tempfile

import broker
from broker import read, require, save
from dataset import PRESETS, directory, sha
from experiment import selection, WORKER_SLACK, SETUP

SRC = Path(__file__).resolve().parent
BASE = SRC.parent
BIN = BASE/'build/bin'
LIB = BASE/'build/runtime'


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def message(kind, payload):
    print(kind, json.dumps(payload, separators=(',', ':')), flush=True)


def receive():
    line = sys.stdin.readline()
    require(line, 'SSH coordinator disconnected')
    return json.loads(line)


def cores(ids):
    require(isinstance(ids, list) and len(set(ids)) == len(ids)
            and all(type(i) is int for i in ids) and set(ids) <= os.sched_getaffinity(0),
            'invalid CPU list or outside process affinity')
    keys = [Path(f'/sys/devices/system/cpu/cpu{i}/topology/thread_siblings_list').read_text()
            for i in ids]
    require(len(set(keys)) == 8 and len(ids) in (8, 16) and all(keys.count(k)*8 == len(ids) for k in keys),
            'select eight distinct physical cores with equal SMT widths')


def preflight(row, is_worker, seconds):
    cpus = row['cpus'] if is_worker else row['cpus'] + [row['broker_cpu']]
    cores(cpus)
    if not is_worker:
        require(len(cpus) == 8, 'use seven controller CPUs and one Kafka CPU')
    ips = subprocess.check_output(['ip', '-o', '-4', 'addr', 'show', 'scope', 'global'], text=True)
    require(row['host'] in [l.split()[3].split('/')[0] for l in ips.splitlines()],
            'private IPv4 does not belong to this host. Check login order and experiment LAN.')
    synced = subprocess.check_output(
        ['timedatectl', 'show', '-p', 'NTPSynchronized', '--value'], text=True).strip()
    require(synced == 'yes', 'synchronize node clocks before starting')
    total_kib = int(next(line.split()[1] for line in Path('/proc/meminfo').read_text().splitlines()
                         if line.startswith('MemTotal:')))
    if is_worker:
        require(total_kib > 30517*1024, 'insufficient memory for a 30517 MiB worker scope')
        import resource
        hard = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
        require(hard == resource.RLIM_INFINITY or hard >= 32768, 'raise the hard open-file limit to 32768')
        ctrls = Path(f'/sys/fs/cgroup/user.slice/user-{os.getuid()}.slice/user@{os.getuid()}.service'
                     '/cgroup.controllers').read_text().split()
        require({'cpu', 'memory', 'pids'} <= set(ctrls), 'check cgroup v2 delegation for cpu memory pids')
        require(shutil.which('newuidmap') and shutil.which('newgidmap'), 'install uidmap on worker')
        for kind in ('uid', 'gid'):
            import pwd
            login = pwd.getpwuid(os.getuid()).pw_name
            ranges = Path('/etc/sub'+kind).read_text().splitlines()
            require(any(l.split(':')[0] in (login, str(os.getuid())) and int(l.split(':')[-1]) >= 65536
                        for l in ranges), f'assign 65536 subordinate {kind}s')
    # Per case. Size for logs, Kafka (no retention cuts), journals and replay input (RRAE).
    need = (2 + 36*seconds/86400) if is_worker else (5 + 175*seconds/86400)
    free = shutil.disk_usage(BASE).free
    require(free >= need*(1 << 30), f'need at least {need:.1f} free GiB in {BASE} for this case')
    # Preserve hardware comparability without recording host or processor identifiers.
    models = sorted({line.split(':', 1)[1].strip() for line in Path('/proc/cpuinfo').read_text().splitlines()
                     if line.split(':', 1)[0].strip() == 'model name'})
    require(len(models) == 1 and models[0], 'need a single reported CPU model on each node')
    return dict(architecture=os.uname().machine, model=models[0], cpus=cpus, total_kib=total_kib, free_bytes=free, synced=synced, python=sys.version.split()[0],
                kernel=os.uname().release, guest_sha256=sha(BIN/'guest'))


def make_request(root, role):
    root.mkdir(mode=0o700)
    key = root/(role+'.key')
    subprocess.run(['openssl', 'genpkey', '-algorithm', 'EC', '-pkeyopt',
                    'ec_paramgen_curve:prime256v1', '-out', key], check=True, timeout=20)
    return subprocess.check_output(['openssl', 'req', '-new', '-key', key, '-subj', '/CN='+role],
                                   text=True, timeout=20)


def worker(run, index, root, request):
    role = f'worker{index}'
    auth = root/'auth'
    row = request['nodes']['workers'][index-1]
    timeout = request['plan']['replay_s'] + WORKER_SLACK
    work = root/f'work{index}'
    require(len(os.fsencode(work/'rk/api.sock')) < 108, 'use a shorter deployment path')
    message('CSR', make_request(auth, role))
    bundle = receive()
    save(auth/'client.json', bundle['client'])
    (auth/'ca.pem').write_text(bundle['ca'])
    (auth/(role+'.pem')).write_text(bundle['certificate'])
    broker.clients(auth, run, index, 'worker')
    mask = ','.join(map(str, row['cpus']))
    work.mkdir(mode=0o700)
    os.environ.update(PYTHONPATH=str(LIB/'python'), MEMOVEN_SCOPE_SECONDS=str(timeout+180))
    signal.alarm(0)
    os.execvp('bash', ['bash', str(SRC/'worker.sh'), 'launch', mask, run, str(index),
                       str(work), str(BIN), '--', sys.executable, '-BS', str(SRC/'worker.py'),
                       str(work), '--auth', str(auth), '--run', run, '--worker', str(index),
                       '--guest', str(BIN/'guest'), '--helper', str(BIN/'helper'),
                       '--capacity', '30517', '--nominal',str(request['plan']['gb']*10**9), '--seconds', str(timeout)])


def stage_custom(name, content):
    path = directory(name)
    if name in PRESETS:
        require(not content, 'cannot replace preset files')
        return
    require(set(content) == {'config.json', 'azure.csv', 'r1.csv'}, 'send both maps and configuration')
    if path.exists():
        require(all((path/k).read_text() == text for k, text in content.items()),
                'custom configuration changed on controller. Use a new name.')
    else:
        path.parent.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
            dest = Path(tmp)/name
            dest.mkdir()
            for k, text in content.items():
                (dest/k).write_text(text)
            dest.rename(path)


def controller(run, root, request):
    plan, nodes = request['plan'], request['nodes']
    name, case, workers = plan['config'], plan['case'], plan['workers']
    master = nodes['controller']
    private = root/'broker'
    stage_custom(name, request['custom'])
    path, body, info = selection(name, case, plan['measured_s'], workers)
    require(plan == info, 'local and deployed input, policy or window differ. Redeploy matching files.')
    result = root/'output'
    result.mkdir(mode=0o700)
    (result/'policy.cfg').write_text(body)
    save(result/'nodes.json', nodes)
    config = result/'config'
    config.mkdir()
    for file in ('config.json', 'azure.csv', 'r1.csv'):
        shutil.copyfile(directory(name)/file, config/file)
    info.update(run=run, nodes_sha256=sha(result/'nodes.json'), control_sha256=sha(BIN/'control'),
                started=now(), status='initializing', diagnostics=request['diagnostics'])
    save(result/'run.json', info)
    csr = receive()
    require(set(csr) == {f'worker{i}' for i in range(1, workers+1)}, 'missing worker request')
    os.sched_setaffinity(0, [master['broker_cpu']])
    try:
        broker.initialize(private, LIB, run, workers, master['host'], master['port'],
                          master['quorum_port'], master['heap_mib'], requests=csr)
        status = broker.manage(private, 'start', timeout=120)
        require(status['status'] == 'ready' and status['topics'] == 2*workers, 'wrong broker routes')
        info['broker'] = {k: status[k] for k in ('topics', 'acl_count', 'heap_mib', 'status')}
        message('BUNDLES', dict(client=read(private/'client.json'), ca=(private/'ca.pem').read_text(),
                                certificates=[(private/f'worker{i}.pem').read_text()
                                              for i in range(1, workers+1)]))
        require(receive() == {'ready': workers}, 'workers not ready')
        require(broker.manage(private, 'check')['run'] == run, 'wrong broker')
        os.sched_setaffinity(0, master['cpus'])
        signal.alarm(0)
        info.update(status='running', replay_started=now())
        save(result/'run.json', info)
        env = dict(os.environ, PYTHONPATH=str(LIB/'python'), MEMOVEN_BRIDGE=str(SRC/'bridge.py'),
                   MEMOVEN_BROKER=str(private), MEMOVEN_PYTHON=sys.executable)
        if request['diagnostics']:
            env['RR_DENIAL'] = 'denial.csv'
        args = [BIN/'control', run, str(workers), path, str(plan['replay_s'])]
        with (result/'controller.log').open('x') as log:
            started = time.monotonic()
            limit = started+plan['replay_s']+WORKER_SLACK-300
            with subprocess.Popen(args, env=env, cwd=result, stdout=log, stderr=subprocess.STDOUT) as proc:
                try:
                    while True:
                        try:
                            info['exit_code'] = proc.wait(timeout=min(30, max(0, limit-time.monotonic())))
                            break
                        except subprocess.TimeoutExpired:
                            now_s = time.monotonic()
                            if now_s >= limit:
                                raise TimeoutError('controller session exceeded its watchdog')
                            print('RUNNING', run, int(now_s-started), flush=True)
                except BaseException:
                    proc.kill()
                    raise
                if proc.returncode:
                    raise subprocess.CalledProcessError(proc.returncode, args)
        info['status'] = 'drained'
    finally:
        try:
            if (private/'instance.json').is_file():
                stopped = broker.manage(private, 'stop', timeout=90)
                info['broker_stop'] = stopped['status']
                require(not stopped.get('forced'), 'forced Kafka shutdown')
        finally:
            if info['status'] != 'drained' or info.get('broker_stop') != 'stopped':
                info['status'] = 'failed'
            info['finished'] = now()
            save(result/'run.json', info)
    print('DRAINED', run, flush=True)


def interrupt(signum, frame):
    raise InterruptedError(f'role interrupted by signal {signum}')


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('run')
    parser.add_argument('index', type=int)
    args = parser.parse_args()
    run, index = args.run, args.index
    require(os.getuid() != 0 and re.fullmatch('r[0-9a-f]{16}', run), 'invalid run or root account')
    for sig in (signal.SIGHUP, signal.SIGTERM, signal.SIGALRM):
        signal.signal(sig, interrupt)
    signal.alarm(SETUP)
    request = receive()
    plan, nodes = request['plan'], request['nodes']
    require(0 <= index <= len(nodes['workers']) == plan['workers'] and type(plan['workers']) is int and 1 <= plan['workers'] <= 16,
            'wrong worker count')
    root = BASE/'runs'/run
    root.mkdir(parents=True, mode=0o700)
    with (BASE/'deployment.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.set_inheritable(lock.fileno(), True)
        row = nodes['workers'][index-1] if index else nodes['controller']
        save(root/'resources.json', preflight(row, index, plan['replay_s']))
        if index:
            worker(run, index, root, request)
        else:
            controller(run, root, request)


if __name__ == '__main__':
    main()
