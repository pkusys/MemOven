#!/usr/bin/env python3
"""MemOven artifact driver. Listing or preparing cases never starts a replay."""
import argparse
import csv
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import zipfile

sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT/'src'))

import dataset as ds
from cluster import Cluster, inventory, BASES, package
from evidence import FIGURES, audited, collect_cases, records, required
from experiment import GROUPS, cases, matrix, selection

DEFAULT_PRESET = '3h4'



def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='action', required=True)

    def target(p, *, required=False, subset=True):
        p.add_argument('--cluster', type=Path, default=Path('cluster.local.json') if required else None)
        if subset:
            p.add_argument('--first-four', action='store_true', help='use workers 1 through 4 of a 16-worker deployment')

    seconds_help = ('measured seconds after warm-up. The configured duration in seconds selects a full run.')

    def length(p):
        g = p.add_mutually_exclusive_group(required=True)
        g.add_argument('--seconds', type=int, help=seconds_help)
        g.add_argument('--full', action='store_true', help='explicitly authorize the full configured length')

    def config(p):
        p.add_argument('config', help='3h4, 3h16, 24h16 or saved name')

    def preset(p):
        p.add_argument('config', nargs='?',
                       help=f'3h4, 3h16, 24h16 or saved name (default {DEFAULT_PRESET})')

    def results(p):
        p.add_argument('--results', type=Path, default=ROOT/'results',
                       help='local result root with run folders, optionally under one folder per group')

    def reuse(p):
        results(p)
        p.add_argument('--attempts', nargs='+', help='one run ID per ambiguous case. Unambiguous cases are kept.')
        p.add_argument('--merge-groups', action='store_true',
                       help='confirm equivalent hardware and audit distinct deployments together')

    def choice(p):
        p.add_argument('choice', nargs='?', help='case ID, main, memory, all or fig7/8/9/10/12')
        p.add_argument('--figure', type=int, choices=FIGURES, nargs='+',
                       help='use the union of these figures, with each case listed once')

    def plot(p):
        p.add_argument('--figure', type=int, choices=FIGURES, nargs='+', default=FIGURES)
        p.add_argument('--out', type=Path, help='new output directory')

    p = sub.add_parser('verify-package', help='check the file inventory and hashes offline')
    p.add_argument('--strict', action='store_true', help='also reject unlisted paths in a clean extraction')
    p = sub.add_parser('plan', help='print cases and minimum replay time as CSV')
    preset(p)
    p.add_argument('--all-presets', action='store_true', help='list every preset without a configuration name')
    choice(p)
    p.add_argument('--seconds', type=int, help=seconds_help)
    target(p)
    reuse(p)
    p.add_argument('--remaining', action='store_true', help='audit local results and list only missing cases')
    p = sub.add_parser('create', help='save a new whole-function and time selection')
    config(p)
    p.add_argument('--workers', type=int, required=True, choices=range(1, 17))
    p.add_argument('--minutes', type=int, required=True)
    p.add_argument('--warmup', type=int, default=0)
    for src in ds.SIZES:
        p.add_argument('--'+src+'-start', type=int, required=True)
        p.add_argument('--'+src+'-functions', type=int, required=True)
    p.add_argument('--selection-seed', '--seed', dest='seed', type=int, default=0)
    p = sub.add_parser('expand', help='write or verify cached replay input')
    preset(p)
    p.add_argument('source', nargs='?', choices=[*ds.SIZES, 'both'], default='both')
    p = sub.add_parser('check', help='validate inputs through the C++ reader and ledger, no replay')
    p.add_argument('config', nargs='?')
    choice(p)
    p.add_argument('--seconds', type=int, help=seconds_help)
    p.add_argument('--report', type=Path, help='new JSON input and ledger report')
    sub.add_parser('selftest', help='check the preset matrix and the full 3h16 R1 input offline')
    p = sub.add_parser('inventory', help='map ordered SSH aliases to the private LAN')
    p.add_argument('logins', type=Path)
    p.add_argument('--workers', type=int, required=True, choices=range(1, 17))
    p.add_argument('--scratch', choices=BASES, default='/var/tmp')
    p.add_argument('--lan', type=Path, default=ROOT/'cloudlab/nodes.json')
    p.add_argument('--out', type=Path, default=Path('cluster.local.json'))
    p = sub.add_parser('deploy', help='build on the controller and stage worker binaries')
    target(p, required=True, subset=False)
    p.add_argument('--prepare', action='store_true', help='dedicated Ubuntu 24.04 kit, uses sudo on workers')
    p.add_argument('--resume', action='store_true', help='finish a partial deployment of this release')
    p = sub.add_parser('run', help='start one case or an explicit group on deployed hosts')
    preset(p)
    choice(p)
    length(p)
    target(p, required=True)
    reuse(p)
    p.add_argument('--diagnostics', action='store_true', help='also collect verbose controller and worker logs')
    p = sub.add_parser('retry', help='new attempt with the same configuration, inputs and length')
    p.add_argument('attempt', type=Path)
    target(p, required=True)
    length(p)
    p = sub.add_parser('cleanup', help='stop a specified attempt and collect logs after interruption')
    p.add_argument('attempt', type=Path)
    target(p, required=True)
    p = sub.add_parser('recover', help='finish collecting a drained attempt and audit without replay')
    p.add_argument('attempt', type=Path)
    target(p, required=True)
    p = sub.add_parser('purge', help='remove only this deployment after all runs are collected')
    target(p, required=True, subset=False)
    p = sub.add_parser('runs', help='list local attempts and recovery state as CSV')
    results(p)
    p = sub.add_parser('audit', help='repeat input, response, budget and shutdown checks')
    p.add_argument('attempt', type=Path, help='local result directory or latest')
    p.add_argument('--spot-check', action='store_true', help='rerun one measured call per program locally')
    results(p)
    p = sub.add_parser('figures', help=f'audit and plot existing full cases, default {DEFAULT_PRESET}')
    preset(p)
    plot(p)
    reuse(p)
    p.add_argument('--seconds', type=int, help=seconds_help+' Default to full results.')
    p = sub.add_parser('example', help='Plot a 30-minute example from a different input')
    plot(p)
    args = parser.parse_args()
    if args.action in ('plan', 'run', 'expand', 'check') and args.config is not None:
        # A single case or group can stand alone. An existing custom name
        # keeps its meaning even when it also names a selection.
        if args.action == 'expand':
            token = args.config in (*ds.SIZES, 'both') and args.source == 'both'
        else:
            token = (args.choice is None and
                     (args.config in GROUPS or args.config in {f'fig{i}' for i in FIGURES}
                      or args.config in {row['case'] for row in cases()}))
        if token and not ds.directory(args.config).exists():
            if args.action == 'expand':
                args.source = args.config
            else:
                args.choice = args.config
            args.config = DEFAULT_PRESET if args.action == 'check' else None
        if args.action == 'plan' and args.all_presets and args.config is not None:
            parser.error('choose a configuration or --all-presets')
    if args.action in ('plan', 'expand', 'run', 'figures') and not getattr(args, 'all_presets', False):
        args.config = args.config or DEFAULT_PRESET
    return args


def chosen(args, name, workers=None):
    ds.require(not (args.figure and args.choice), 'use either a case/group or --figure')
    if args.action == 'run':
        ds.require(args.choice or args.figure, 'select a case/group or --figure before starting a run')
    rows = list(matrix(name, args.choice or 'all', args.seconds, workers))
    if args.figure:
        need = required(args.figure)
        rows = [r for r in rows if r['case'] in need]
    return rows


def todo(args, name, cluster=None):
    rows = chosen(args, name, cluster.n if cluster else None)
    if not (args.action == 'run' or args.remaining):
        ds.require(not args.attempts and not args.merge_groups, 'pass --remaining to inspect results')
        return rows
    ds.require(not args.attempts or args.config, 'supply a configuration when using --attempts')
    available, _, missing = collect_cases(name, [r['case'] for r in rows], results=args.results,
                                          seconds=args.seconds, attempts=args.attempts,
                                          merge_groups=args.merge_groups, complete=False,
                                          cluster=cluster, launching=args.action == 'run')
    for case, (_, _, run) in available.items():
        print('REUSE', name, case, run, file=sys.stderr)
    return [row for row in rows if row['case'] in missing]


def show_plan(args):
    ds.require(args.cluster or not args.first_four, '--first-four needs --cluster')
    cluster = Cluster(args.cluster, args.first_four) if args.cluster else None
    names = [args.config] if args.config else ds.PRESETS
    rows = [row for name in names for row in todo(args, name, cluster)]
    first = rows[0] if rows else chosen(args, names[0])[0]
    table = csv.DictWriter(sys.stdout, fieldnames=list(first), lineterminator='\n')
    table.writeheader()
    table.writerows(rows)
    print(f'{len(rows)} cases, {sum(r["replay_s"] for r in rows)/60:g} min replay plus setup, drain '
          'and collection. No execution.', file=sys.stderr)


def check(args):
    binary = ROOT/'build/bin/check'
    sources = [*list((ROOT/'src').glob('*.hpp')), ROOT/'src/check.cpp']
    if not binary.is_file() or any(p.stat().st_mtime_ns > binary.stat().st_mtime_ns for p in sources):
        binary.parent.mkdir(exist_ok=True, parents=True)
        subprocess.run(['g++', '-std=c++17', '-O3', str(ROOT/'src/check.cpp'), '-o', str(binary)], check=True)
    if args.report:
        ds.require(not args.report.exists(), f'{args.report} already exists. Use a new --report path.')
    checks = []
    with tempfile.TemporaryDirectory(dir=ROOT/'build') as tmp:
        policy = Path(tmp)/'policy.cfg'
        for name in ([args.config] if args.config else ds.PRESETS):
            for row in chosen(args, name):
                path, body, plan = selection(name, row['case'], args.seconds, row['workers'])
                policy.write_text(body)
                lines = subprocess.check_output([binary, policy, str(row['workers']), path, str(row['replay_s'])],
                                                text=True).splitlines()
                h, b, d = (line.split() for line in lines[:3])
                if plan['method'] == 'oven':
                    base = dict(line.split() for line in (ROOT/'config/oven.cfg').read_text().splitlines())
                    margin = max(1, round(int(base['margin_bytes'])*row['workers']/16))
                    ds.require(int(h[7]) == margin, 'reader and configured planning margin differ')
                ds.require(h[0] == 'CHECK' and list(map(int, h[1:7])) == [plan[k] for k in
                           ('start_us','end_us','functions','requests','measured')]+[plan['gb']*1_000_000_000]
                           and int(b[3]) == plan['workers']*plan['gb']*1_000_000
                           and d[:2] == ['DIRECT', ds.REPLAY_FORMAT] and int(d[2]) == plan['carry'], 'reader, selection or budget mismatch')
                print('CHECK', name, row['case'], 'measured', h[5], 'carry', d[2],
                      'available_GB', float(b[8])/1e6, 'zero_us', b[11], flush=True)
                checks.append(dict(plan=plan, pressure_digest=b[2], capacity_kb=int(b[3]),
                                   mean_available_gb=float(b[8])/1e6, zero_us=int(b[11]),
                                   longest_zero_us=int(d[-1]), peak_charge_kb=int(d[3])))
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        with args.report.open('x') as f:
            json.dump(dict(release=ds.sha(ROOT/'SHA256SUMS'), checks=checks), f, indent=2)
            f.write('\n')
        print('WROTE', args.report)
    print('PASSED', len(checks), 'input and ledger checks')


def interrupted(sig, frame):
    raise InterruptedError(f'interrupted by signal {sig}')


def main():
    os.umask(0o077)
    args = arguments()
    cmd = args.action
    if cmd not in ('cleanup', 'purge', 'runs', 'deploy'):
        allow_pointers = cmd == 'example' or (cmd == 'plan' and not args.remaining)
        files = package(strict=getattr(args, 'strict', False), allow_pointers=allow_pointers)
    if cmd == 'verify-package':
        print('VERIFIED', len(files)-1, 'files, manifest SHA-256', ds.sha(ROOT/'SHA256SUMS'))
    elif cmd == 'create':
        print('SAVED', ds.create(args.config, args.workers, args.minutes, args.warmup,
                                {s:getattr(args,s+'_start') for s in ds.SIZES},
                                {s:getattr(args,s+'_functions') for s in ds.SIZES}, args.seed))
    elif cmd == 'expand':
        for src in (ds.SIZES if args.source == 'both' else [args.source]):
            start = time.monotonic()
            path, meta, hit = ds.expand(args.config, src)
            print(json.dumps(dict(**meta['stats'], source=src, config=args.config, bytes=meta['bytes'],
                                  path=str(path), reused=hit, elapsed_s=round(time.monotonic()-start, 3))),
                  flush=True)
    elif cmd == 'check':
        check(args)
    elif cmd == 'selftest':
        import unittest
        checks = ('test_replay.MatrixTests.test_matrix',
                  'test_workflow.InputTests.test_format_and_carry')
        sys.path.insert(0, str(ROOT/'tests'))
        loader = unittest.TestLoader()
        suite = loader.loadTestsFromNames(checks)
        if not checks or loader.errors or suite.countTestCases() != len(checks):
            raise SystemExit('ERROR Incomplete offline checks. Use a clean extraction.')
        result = unittest.TextTestRunner(verbosity=2).run(suite)
        if not result.wasSuccessful() or result.testsRun != len(checks) or result.skipped:
            raise SystemExit(1)
    elif cmd == 'plan':
        show_plan(args)
    elif cmd == 'example':
        from figures import example, DEMO
        print(DEMO)
        print('WROTE', example(args))
    elif cmd == 'inventory':
        inventory(args.logins, args.out, args.workers, args.scratch, args.lan)
        print('SAVED', args.out, 'Check the order, private IPs and CPU IDs before deployment.')
    elif cmd == 'deploy':
        Cluster(args.cluster).deploy(args.prepare, args.resume)
    elif cmd == 'purge':
        Cluster(args.cluster).purge()
    elif cmd == 'figures':
        from figures import generate
        print('WROTE', generate(args))
    elif cmd == 'runs':
        table = csv.writer(sys.stdout,lineterminator='\n')
        table.writerow(('run','status','config','case','workers','warmup_s','measured_s','collected','cleaned','retry_of'))
        for path, state in records(args.results):
            p = state['plan']
            table.writerow((path.name,state['status'],p['config'],p['case'],p['workers'],p['warmup_s'],p['measured_s'],
                            state.get('collected',False),state.get('cleaned',False),state.get('retry_of')))
    elif cmd == 'audit':
        if args.attempt == Path('latest'):
            attempts = records(args.results)
            ds.require(attempts,'no recorded attempts in results')
            args.attempt = attempts[-1][0]
        state = ds.read(args.attempt/'attempt.json')
        summary, meta = audited(args.attempt, state)
        print('VERIFIED', state['run'], 'requests', summary['requests'], 'measured', summary['measured'],
              'commands', summary['commands'], 'cold_pct', summary['cold_pct'], summary['overall'])
        print('ANSWERS SHA256', meta['answer_sha256'])
        print('WORKERS DRAINED', len(summary['peak_bytes']), 'peak bytes', *summary['peak_bytes'])
        if args.spot_check:
            from answers import spot_check
            checks = spot_check(args.attempt, state['plan'])
            print('GUEST SAMPLE VERIFIED', len(checks), 'programs', json.dumps(checks))
    else:
        from session import launch, recover, check_attempt
        cluster = Cluster(args.cluster, args.first_four)
        for sig in (signal.SIGHUP, signal.SIGTERM):
            signal.signal(sig, interrupted)
        if cmd in ('cleanup', 'recover'):
            recover(cluster, args.attempt, stop=cmd=='cleanup')
        elif cmd == 'retry':
            state = check_attempt(cluster, args.attempt)
            ds.require(state['status'] in ('failed', 'interrupted'), 'retry requires a failed or interrupted attempt')
            plan = state['plan']
            ds.require(state.get('cleaned'), 'run cleanup on the interrupted attempt first')
            ds.require(not state.get('drained') or state.get('audit_failed'),
                       'this attempt drained. Use recover to finish collection without a new replay.')
            ds.require((args.full and plan['full']) or args.seconds == plan['measured_s'],
                       f'retry requires --seconds {plan["measured_s"]} or --full for an original full case')
            _, _, missing = collect_cases(plan['config'], [plan['case']], results=args.attempt.parent,
                                          seconds=plan['measured_s'], complete=False,
                                          cluster=cluster, launching=True)
            ds.require(missing, 'this case has already completed. No retry started.')
            launch(cluster, plan['config'], plan['case'], args.seconds, state['diagnostics'], state, results=args.attempt.parent)
        elif cmd == 'run':
            jobs = todo(args, args.config, cluster)
            print(f'{args.config}, {cluster.n} workers, {len(jobs)} new case(s), '
                  f'{sum(r["replay_s"] for r in jobs)} replay seconds before setup, drain and collection',
                  flush=True)
            if not jobs:
                print('COMPLETE All selected cases already passed audit. No replay started.')
                return
            # Avoid running one source for hours before finding an empty window in another.
            by_source = {}
            for row in jobs:
                by_source.setdefault(row['source'], row['case'])
            if len(by_source) > 1:
                for case in by_source.values():
                    selection(args.config, case, args.seconds, cluster.n)
            for row in jobs:
                launch(cluster, args.config, row['case'], args.seconds, args.diagnostics, results=args.results)


if __name__ == '__main__':
    try:
        main()
    except KeyError as exc:
        raise SystemExit(f'ERROR Missing field {exc}. Check the release, workload configuration and run records.') from None
    except (ValueError, RuntimeError, OSError, TypeError, IndexError,
            zipfile.BadZipFile, subprocess.SubprocessError) as exc:
        raise SystemExit(f'ERROR {exc}') from None
