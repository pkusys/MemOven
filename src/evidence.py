"""Select measured cases without starting a replay or guessing between attempts."""
import json
import re
import sys

from answers import fingerprint
from cluster import LABEL, validate
from dataset import ROOT, read, require, sha
from experiment import bounds, cases, load
from metrics import verify

RUN = re.compile(r'r[0-9a-f]{16}')
DIGEST = re.compile(r'[0-9a-f]{64}')
FIGURES = (7, 8, 9, 10, 12)


def required(figures):
    """Use case order from the matrix. Overlapping figures share the same case."""
    require(figures and set(figures) <= set(FIGURES), 'select figures 7, 8, 9, 10 or 12')
    names = {row['case'] for n in figures for row in cases('fig'+str(n))}
    return [r['case'] for r in cases() if r['case'] in names]


def records(root):
    """One result root or immediate per-group subdirectories. Never read example data."""
    paths = [*root.glob('r*/attempt.json'), *root.glob('*/r*/attempt.json')]
    found, seen = [], set()
    for path in sorted(paths):
        folder = path.parent
        if not RUN.fullmatch(folder.name):
            continue
        require(not path.is_symlink() and not folder.is_symlink()
                and path.resolve().is_relative_to(root.resolve()), 'unexpected result link')
        require(folder.name not in seen, f'duplicate copy of {folder.name}. Keep one copy in this result root.')
        seen.add(folder.name)
        state = read(path)
        require(state.get('run') == folder.name, f'{folder.name} has a different recorded run ID')
        found.append((folder, state))
    return sorted(found, key=lambda pair: pair[1]['started_ns'])


def deployment_receipt(state, info, master):
    """Every completed session has its own drain and pre-launch build record."""
    from cluster import BINARIES
    builds = state.get('binaries')
    require(state.get('drained') is True and isinstance(builds,dict), 'missing drain or build receipt')
    require(set(builds) == set(BINARIES)
            and all(isinstance(x,str) and DIGEST.fullmatch(x) for x in builds.values())
            and builds['control'] == info['control_sha256'] and builds['guest'] == master['guest_sha256'],
            'binary digests disagree with the deployment check')
    return builds


def audited(folder, state):
    """Check the unchanged run envelope, re-read raw evidence, then match the stored summary."""
    run = state['run']
    require(RUN.fullmatch(run) and folder.name == run and state.get('status') == 'complete',
            f'{run} is not a complete attempt in its original directory')
    require(state['release'] == sha(ROOT/'SHA256SUMS'),
            f'{run} has a different release. Use matching code and results.')
    require(LABEL.fullmatch(state['deployment']), 'bad deployment ID')
    plan, nodes = state['plan'], state['nodes']
    require(len(nodes['workers']) == plan['workers'], f'{run} has a different worker count')
    require(state['started_ns'] < state['finished_ns'], f'{run} has inconsistent timestamps')
    # Validate topology without recording SSH targets in a result.
    validate(dict(label=state['deployment'], scratch='/var/tmp', nodes=nodes,
                  logins=[f'node{i}' for i in range(plan['workers']+1)]))
    summary = verify(folder, state)
    require(json.loads(json.dumps(summary)) == read(folder/'summary.json'),
            f'{run} summary differs from the collected evidence')
    out = folder/'controller/output'
    info = read(out/'run.json')
    master = read(folder/'controller/resources.json')
    workers = [read(folder/f'worker{i}/resources.json') for i in range(1, plan['workers']+1)]
    require(DIGEST.fullmatch(info['control_sha256']) and DIGEST.fullmatch(master['guest_sha256']),
            'missing binary digest')
    builds = deployment_receipt(state,info,master)
    require(all(w['total_kib'] > 30517*1024 and w['free_bytes'] >=
                (2+36*plan['replay_s']/86400)*(1 << 30) for w in workers)
            and master['free_bytes'] >= (5+175*plan['replay_s']/86400)*(1 << 30),
            'recorded resources below the required capacity')
    roles = [master, *workers]
    require(len(master['cpus']) == 8 and all(len(w['cpus']) in (8, 16) for w in workers)
            and all(len(set(x['cpus'])) == len(x['cpus']) for x in roles),
            'unexpected CPU allocation')
    require(all(x.get('architecture') == 'x86_64' and isinstance(x.get('model'), str)
                and x['model'].strip() for x in roles), 'missing x86-64 CPU model receipt')
    vector = fingerprint(out/'responses.csv', plan['requests'])
    meta = dict(run=run, release=state['release'], deployment=state['deployment'], binaries=builds,
                topology_sha256=info['nodes_sha256'], input_sha256=plan['input_sha256'],
                input_version=plan['input_version'], input_key=plan['input_key'],
                policy_sha256=plan['policy_sha256'], control_sha256=info['control_sha256'],
                guest_sha256=master['guest_sha256'], answer_sha256=vector,
                response_sha256=summary['response_sha256'], summary_sha256=sha(folder/'summary.json'),
                replay_started=info['replay_started'], finished=info['finished'],
                started_ns=state['started_ns'], finished_ns=state['finished_ns'],
                workers=plan['workers'], warmup_s=plan['warmup_s'], measured_s=plan['measured_s'],
                start_minute=plan['start_min'], full=plan['full'], source=plan['source'],
                config=plan['config'], capacity_gb=plan['gb'],
                cpu_models=[x['model'] for x in roles], architectures=[x['architecture'] for x in roles],
                role_cpus=[x['cpus'] for x in roles], kernels=[x['kernel'] for x in roles],
                python=[x['python'] for x in roles], ram_kib=[x['total_kib'] for x in roles])
    return summary, meta


def compatible(provenance, allow_merge):
    """Match binary versions, resources, source inputs and membership in each deployment."""
    groups, sources = {}, {}
    signature = None
    for name, x in provenance.items():
        dep = x['deployment']
        group = (x['topology_sha256'], x['role_cpus'], x['ram_kib'])
        require(groups.setdefault(dep, group) == group, f'{name} changed the recorded deployment')
        shape = (x['config'], x['release'], x['control_sha256'], x['guest_sha256'], x.get('binaries'),
                 x['workers'], x['warmup_s'], x['measured_s'], x['full'], x['input_version'],
                 x['kernels'], x['python'], [len(c) for c in x['role_cpus']],
                 x['architectures'], x['cpu_models'],
                 # Kernel reservations vary slightly even on matching nodes.
                 [(k+(1<<19)) >> 20 for k in x['ram_kib']])
        if signature is None:
            signature = shape
        require(shape == signature, 'different release, binaries, resources, scale or timing')
        key = (x['input_key'], x['input_sha256'], x['start_minute'], x['answer_sha256'])
        require(sources.setdefault(x['source'], key) == key,
                f"{x['source']} requests, answers or measurement window differ")
    require(allow_merge or len(groups) <= 1,
            'multiple deployments. Confirm equivalent hardware, then pass --merge-groups explicitly.')


def missing_commands(config, missing, seconds, results):
    import shlex
    length = ['--full'] if seconds is None else ['--seconds', str(seconds)]
    dest = [] if results.resolve() == (ROOT/'results').resolve() else ['--results', str(results)]
    return '\n'.join(shlex.join(['python3', '-BS', 'ae.py', 'run', config, name, *length, *dest])
                     for name in missing)


def collect_cases(config, need, *, results, seconds=None, attempts=None, merge_groups=False,
                  complete=True, cluster=None, launching=False):
    """Return audited summaries, their deployment evidence and the exact outstanding list."""
    cfg = load(config)
    warm, stop = bounds(cfg, seconds)
    pool = {name: [] for name in need}
    ids = set(attempts or ())
    require(len(ids) == len(attempts or ()) and all(RUN.fullmatch(r) for r in ids),
            'use distinct complete run IDs with --attempts')
    matched = set()
    for folder, state in records(results):
        p = state['plan']
        unfinished = state['status'] == 'opening' or not state.get('cleaned')
        if launching and unfinished and cluster and cluster.label == state['deployment']:
            raise ValueError(f'{folder.name} is still open on this deployment. Inspect it and finish recovery.')
        if (p['config'] != config or p['case'] not in pool or p['measured_s'] != stop-warm):
            continue
        if launching and unfinished:
            raise ValueError(f'{folder.name} is still open. Inspect it and finish recovery before another run.')
        if (launching and state['status'] != 'complete' and state.get('drained')
                and not state.get('audit_failed')):
            raise ValueError(f'{folder.name} has drained. Use recover before any further replay.')
        if state['status'] != 'complete':
            continue
        pool[p['case']].append((folder, state))
        matched.add(folder.name)
    require(ids <= matched, 'wrong configuration, length, case or incomplete run in --attempts: '
            + ', '.join(sorted(ids-matched)))
    # Selecting one duplicate must never cause other, unique successes to be replayed.
    for case, entries in pool.items():
        chosen = [item for item in entries if item[0].name in ids]
        if chosen:
            pool[case] = chosen
    ambiguous = [k for k,v in pool.items() if len(v) > 1]
    require(not ambiguous, 'multiple completed results for '+', '.join(ambiguous)
            +'. Use --attempts with one ID per ambiguous case or isolate the result directories.')
    found, provenance = {}, {}
    for name, entries in pool.items():
        if not entries:
            continue
        folder, state = entries[0]
        require(state['plan']['full'] == (stop == bounds(cfg, None)[1]), 'inconsistent prefix flag')
        if cluster is not None and not merge_groups:
            require(cluster.label == state['deployment'] and cluster.nodes == state['nodes'],
                    f'{name} belongs to a different deployment. Use its inventory or confirm --merge-groups.')
        print('AUDIT', name, state['run'], file=sys.stderr, flush=True)
        summary, meta = audited(folder, state)
        found[name] = (state['plan'], summary, state['run'])
        provenance[name] = meta
    compatible(provenance, merge_groups)
    missing = [name for name in need if name not in found]
    if complete and missing:
        raise ValueError(f'missing completed cases for {config} ({stop-warm}s measured). '
                         'Check the inventory before running these commands.\n'
                         +missing_commands(config, missing, seconds, results))
    return found, provenance, missing
