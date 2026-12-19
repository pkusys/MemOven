import argparse
import csv
import datetime
import fcntl
import json
import os
from pathlib import Path
import signal
import subprocess
import sys

import broker
from broker import read, require, save
from deps import digest

SRC = Path(__file__).resolve().parent
BASE = SRC.parent
BIN = BASE / 'build/bin'
LIB = BASE / 'build/runtime'
CONFIG = BASE / 'config'
DATA = BASE / 'data'


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def cpus(ids):
    require(isinstance(ids, list) and all(type(n) is int and 0 <= n < 1024 for n in ids)
            and len(ids) == len(set(ids)), 'invalid CPU list')
    return ','.join(map(str, ids))


def assign(ids):
    cpus(ids)
    require(set(ids) <= os.sched_getaffinity(0), 'requested CPU outside current affinity')
    os.sched_setaffinity(0, ids)


def initialize(run, path, directory):
    nodes = read(path)
    workers = nodes['workers']
    master = nodes['controller']
    require(1 <= len(workers) <= 16, 'expected 1 to 16 workers')
    ids = master['cpus'] + [master['broker_cpu']]
    cpus(ids)
    require(len(ids) == 8 and set(ids) <= os.sched_getaffinity(0), 'controller CPU assignment')
    cores = {(Path(f'/sys/devices/system/cpu/cpu{i}/topology/thread_siblings_list')).read_text()
             for i in ids}
    require(len(cores) == 8, 'controller and broker need eight distinct physical cores')
    hosts = {master['host']}
    for row in workers:
        broker.hostname(row['host'])
        hosts.add(row['host'])
        cpus(row['cpus'])
        require(len(row['cpus']) in (8, 16), 'worker needs eight physical cores')
    require(len(hosts) == len(workers)+1, 'duplicate hosts')
    directory.mkdir(parents=True, mode=0o700)
    save(directory/'nodes.json', nodes)
    assign([master['broker_cpu']])
    private = directory/'broker'
    status = broker.initialize(private, LIB, run, len(workers), master['host'],
                               master['port'], master['quorum_port'], master['heap_mib'])
    broker.provision_client(private, directory/'controller', 'controller')
    for i, row in enumerate(workers, 1):
        bundle = directory/f'worker{i}'
        broker.provision_client(private, bundle, f'worker{i}')
        save(bundle/'placement.json', dict(run=run, worker=i, **row))
    return status


def worker(run, index, auth, directory, timeout):
    auth = auth.resolve(strict=True)
    placement = read(auth/'placement.json')
    require(placement['run'] == run and placement['worker'] == index, 'wrong worker bundle')
    broker.clients(auth, run, index, 'worker')
    mask = cpus(placement['cpus'])
    require(set(placement['cpus']) <= os.sched_getaffinity(0), 'worker CPU assignment')
    require(1 <= timeout <= 172800, 'worker timeout out of bounds')
    require(os.getuid() != 0, 'run as an unprivileged user')
    work = directory/f'work{index}'
    require(len(os.fsencode(work/'rk/api.sock')) < 108, 'use a shorter worker path or run ID')
    work.mkdir(parents=True, mode=0o700)
    os.environ['PYTHONPATH'] = str(LIB/'python')
    os.execvp('bash', ['bash', str(SRC/'worker.sh'), 'launch', mask, run, str(index),
                       str(work), str(BIN), '--', sys.executable, '-BS', str(SRC/'worker.py'),
                       str(work), '--auth', str(auth), '--run', run, '--worker', str(index),
                       '--guest', str(BIN/'guest'), '--helper', str(BIN/'helper'),
                       '--capacity', '30517', '--seconds', str(timeout)])


def selection(case, workers):
    with (CONFIG/'cases.csv').open(newline='') as fh:
        rows = [r for r in csv.DictReader(fh) if r['case'] == case]
    require(len(rows) == 1, 'choose one case from config/cases.csv')
    row = rows[0]
    spec = read(DATA/'index.json')['inputs'][row['input']]
    path = DATA / spec['file']
    require(path.stat().st_size == spec['bytes'] and digest(path, 'sha256') == spec['sha256'],
            'input mismatch, fetch the full Git LFS objects')
    policy = CONFIG / row['policy']
    parameters = dict(line.split() for line in policy.read_text().splitlines())
    gb = int(row['capacity_gb'])
    require(gb == 32 and parameters['node'] == '30517', 'invalid capacity')
    parameters.update(capacity_kb=gb*1000000, pressure_base_kb=0, pressure_ppm=1000000)
    if parameters['policy'] == 'oven':
        parameters['margin'] = max(1, round(int(parameters['margin'])*workers/16))
    body = ''.join(f'{k} {v}\n' for k, v in parameters.items())
    return path, body, dict(case=row, input=spec['file'], input_sha256=spec['sha256'],
                            policy_sha256=digest(policy, 'sha256'))


def interrupt(signum, frame):
    raise InterruptedError(f'controller interrupted by signal {signum}')


def controller(run, case, seconds, directory):
    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGHUP, interrupt)
    require(1 <= seconds <= 86400, 'seconds must be between 1 and 86400')
    nodes = read(directory/'nodes.json')
    workers = len(nodes['workers'])
    assign(nodes['controller']['cpus'])
    result = directory/'output'
    path, body, info = selection(case, workers)
    status = broker.manage(directory/'broker', 'check')
    require(status['run'] == run and status['workers'] == workers, 'wrong broker')
    result.mkdir(mode=0o700)
    (result/'policy.cfg').write_text(body)
    info.update(run=run, workers=workers, start_us=0, end_us=seconds*1000000,
                nodes_sha256=digest(directory/'nodes.json', 'sha256'),
                config_sha256=digest(result/'policy.cfg', 'sha256'),
                control_sha256=digest(BIN/'control', 'sha256'),
                started=now(), status='running')
    save(result/'run.json', info)
    env = dict(os.environ, PYTHONPATH=str(LIB/'python'), MEMOVEN_BRIDGE=str(SRC/'bridge.py'),
               MEMOVEN_BROKER=str(directory/'controller'))
    args = [BIN/'control', run, str(workers), path, str(seconds)]
    print('OUTPUT', result, flush=True)
    try:
        with (result/'controller.log').open('x') as log:
            proc = subprocess.run(args, env=env, cwd=result, stdout=log, stderr=subprocess.STDOUT)
        info['exit_code'] = proc.returncode
        proc.check_returncode()
        info['status'] = 'drained'
    finally:
        if info['status'] == 'running':
            info['status'] = 'failed'
        info['finished'] = now()
        save(result/'run.json', info)
    print('DRAINED', run, flush=True)


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description="Start or stop one MemOven role on this host.")
    sub = parser.add_subparsers(dest='role', required=True)
    for role in ('init', 'start', 'stop', 'worker', 'controller'):
        cmd = sub.add_parser(role)
        cmd.add_argument('run')
        if role == 'init':
            cmd.add_argument('nodes', type=Path)
        if role == 'worker':
            cmd.add_argument('index', type=int)
            cmd.add_argument('auth', type=Path)
            cmd.add_argument('--timeout', type=int, default=108000)
        if role == 'controller':
            cmd.add_argument('case')
            cmd.add_argument('--seconds', type=int, default=86400)
    args = parser.parse_args()
    run = args.run
    require(broker.RUN.fullmatch(run) and len(run) <= 24, 'use 1 to 24 letters, digits, - or _')
    directory = BASE/'runs'/run
    if args.role == 'init':
        result = initialize(run, args.nodes, directory)
    elif args.role == 'worker':
        worker(run, args.index, args.auth, directory, args.timeout)
    else:
        with (directory/'session.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if args.role == 'controller':
                return controller(run, args.case, args.seconds, directory)
            if args.role == 'start':
                assign([read(directory/'nodes.json')['controller']['broker_cpu']])
            result = broker.manage(directory/'broker', args.role, timeout=75)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
