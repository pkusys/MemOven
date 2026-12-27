"""Client-side SSH transport, deployment and inventory handling."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import ipaddress
import os
from pathlib import Path
import re
import secrets
import shlex
import subprocess as sp
import sys
import time

from dataset import ROOT, read, require, save, sha
from download import fetch

LOGIN = re.compile(r'(?:[A-Za-z0-9_][A-Za-z0-9._-]*@)?[A-Za-z0-9][A-Za-z0-9.-]*')
BASES = ('/var/tmp', '/mo', '/local')
LABEL = re.compile('[0-9a-f]{12}')
BINARIES = ('check','containerd','containerd-shim-runc-v2','control','guest','helper','rootlesskit','runc')


def parallel(indices, fn):
    with ThreadPoolExecutor(max_workers=17) as ex:
        return list(ex.map(fn, indices))


def inventory(logins, out, workers, scratch, template):
    require(type(workers) is int and 1 <= workers <= 16, 'choose 1 to 16 workers')
    require(not out.exists(), f'{out} already exists. Reuse it or choose another --out.')
    hosts = []
    for line in logins.read_text().splitlines():
        if line.strip() and not line.lstrip().startswith('#'):
            value = line.strip().removeprefix('ssh ').strip()
            require(LOGIN.fullmatch(value), 'use one SSH alias or user@hostname per line, no options')
            hosts.append(value)
    require(len(hosts) >= workers+1, f'need a controller and {workers} workers in the login file')
    nodes = read(template)
    nodes['workers'] = nodes['workers'][:workers]
    require(len(nodes['workers']) == workers, 'not enough private addresses in LAN template')
    obj = dict(logins=hosts[:workers+1], nodes=nodes, scratch=scratch, label=secrets.token_hex(6))
    validate(obj)
    save(out, obj)
    out.chmod(0o600)


def validate(obj):
    require(LABEL.fullmatch(obj['label']) and obj['scratch'] in BASES, 'invalid deployment label or scratch')
    hosts, nodes = obj['logins'], obj['nodes']
    workers = len(nodes['workers'])
    require(1 <= workers <= 16 and len(hosts) == workers+1 and len(set(hosts)) == len(hosts)
            and all(LOGIN.fullmatch(h) for h in hosts), 'need distinct controller and 1 to 16 worker SSH targets')
    addresses = []
    lans = [ipaddress.IPv4Network(n) for n in ('10.0.0.0/8','172.16.0.0/12','192.168.0.0/16')]
    for node in [nodes['controller'], *nodes['workers']]:
        ip = ipaddress.IPv4Address(node['host'])
        require(any(ip in net for net in lans), 'use private LAN IPv4 addresses for Kafka')
        addresses.append(ip)
        cpus = node['cpus']
        if node is nodes['controller']:
            cpus = [*cpus, node['broker_cpu']]
            require(len(cpus) == 8, 'use seven controller cores and one separate broker core')
            ports = [node['port'], node['quorum_port']]
            require(all(type(p) is int and 1024 <= p <= 65535 for p in ports)
                    and len(set(ports)) == 2, 'choose distinct unprivileged broker ports')
        else:
            require(len(cpus) in (8, 16), 'select eight physical cores and equal SMT widths')
        require(len(set(cpus)) == len(cpus) and all(type(i) is int and i >= 0 for i in cpus),
                'CPU numbers must be distinct nonnegative integers')
    require(len(set(addresses)) == workers+1, 'duplicate private LAN addresses')
    require(len({len(w['cpus']) for w in nodes['workers']}) == 1,
            'use the same SMT width on all workers')


def package(strict=False, *, allow_pointers=False):
    """Check all immutable files. Strict mode also checks an untouched extraction."""
    manifest = ROOT/'SHA256SUMS'
    require(manifest.is_file() and not manifest.is_symlink(), 'restore SHA256SUMS from the archive')
    files = ['SHA256SUMS']
    subtrees = {'docs', 'config', 'src', 'cloudlab', 'data', 'tests', 'examples'}
    top = {'build.sh', 'ae.py', '.gitignore', '.gitattributes'}
    for line in manifest.read_text().splitlines():
        digest, name = line.split('  ', 1)
        path = Path(name)
        require(re.fullmatch('[a-f0-9]{64}', digest) and re.fullmatch('[A-Za-z0-9_./-]+', name)
                and str(path) == name and not path.is_absolute() and '..' not in path.parts
                and name not in files, 'bad path, duplicate or digest in SHA256SUMS')
        require(name in top or (path.suffix == '.md' and len(path.parts) == 1)
                or (path.parts[0] == 'docs' and len(path.parts) == 2 and path.suffix == '.md')
                or (path.parts[0] in subtrees and path.parts[0] != 'docs'), 'unexpected deployment member '+name)
        p = ROOT/path
        if path.suffix == '.zip' and p.resolve() == p and p.is_file():
            if allow_pointers and not strict and name in ('data/azure.zip', 'data/r1.zip') and p.stat().st_size < 1024:
                pointer = p.read_bytes()
                spec = rb'version https://git-lfs\.github\.com/spec/v1\noid sha256:([a-f0-9]{64})\nsize [1-9][0-9]*\n?'
                match = re.fullmatch(spec, pointer)
                require(match and match[1].decode() == digest, f'invalid workload pointer for {name}. Run git lfs pull.')
                print(f'WARNING {name} is an LFS pointer. Workload data not verified. Run git lfs pull.', file=sys.stderr)
                files.append(name)
                continue
            with p.open('rb') as archive:
                require(archive.read(4) == b'PK\x03\x04',
                        f'{name} is not a workload ZIP. Run git lfs pull in a checkout or extract the full archive.')
        require(p.resolve() == p and p.is_file() and sha(p) == digest,
                f'package mismatch at {name}. Use a clean extraction.')
        files.append(name)
    essential = top | {'data/VERSION', 'data/memory.json', 'examples/plotting-30min/summary.json.gz', 'data/workloads.csv', 'data/azure.zip', 'data/r1.zip',
                       'data/azure.csv', 'data/r1.csv', 'config/cases.csv', 'src/dataset.py',
                       'src/role.py', 'src/controller.cpp', 'src/guest.cpp', 'README.md'}
    require(essential <= set(files), 'incomplete package inventory')
    declared = set(files)
    parents = {str(p) for name in files for p in Path(name).parents}
    roots = [ROOT] if strict else [ROOT/k for k in subtrees]
    for folder in roots:
        for p in folder.rglob('*'):
            name = str(p.relative_to(ROOT))
            if not strict and '__pycache__' in p.parts:
                continue
            require(not p.is_symlink() and (name in parents if p.is_dir() else name in declared),
                    f'unlisted path {name}. Use a clean extraction.')
    return files


class Cluster:
    def __init__(self, path, first_four=False):
        obj = read(path)
        validate(obj)
        self.path = path
        self.hosts, self.nodes = obj['logins'], obj['nodes']
        if first_four:
            require(len(self.hosts) == 17, '--first-four selects the first four workers of a 1+16 inventory')
            self.hosts = self.hosts[:5]
            self.nodes['workers'] = self.nodes['workers'][:4]
        self.label = obj['label']
        self.base = obj['scratch'] + '/memoven-' + self.label
        self.n = len(self.hosts)-1
        self.indices = range(self.n+1)
        self.workers = range(1, self.n+1)
        self.stamp = sha(ROOT/'SHA256SUMS')
        self.ssh = ['ssh','-T','-oBatchMode=yes','-oStrictHostKeyChecking=yes','-oUpdateHostKeys=no','-oConnectTimeout=20','-oConnectionAttempts=3','-oServerAliveInterval=10',
                    '-oServerAliveCountMax=24','-oForwardAgent=no','-oClearAllForwardings=yes']
        if os.environ.get('AE_SSH_CONFIG'):
            self.ssh += ['-F', os.environ['AE_SSH_CONFIG']]
        if os.environ.get('AE_IDENTITY'):
            self.ssh += ['-oIdentitiesOnly=yes','-i',os.environ['AE_IDENTITY']]

    def safe_error(self, data):
        text = data.decode(errors='replace') if isinstance(data, bytes) else data
        for host in self.hosts:
            text = text.replace(host, '[login]')
            for s in host.split('@'):
                text = text.replace(s, '[node]')
        if os.environ.get('AE_IDENTITY'):
            text = text.replace(os.environ['AE_IDENTITY'], '[identity]')
        return re.sub(r'(?<![0-9a-f])[0-9a-f]{24}(?![0-9a-f])', '[route]', text.strip())[-1900:]

    def command(self, i, cmd, *, enter=True):
        prefix = 'set -eu; umask 077; '
        if enter:
            prefix += (f'test ! -L {self.base}; test -O {self.base}; cd {self.base}; test "$(cat .deployment)" = {self.label}; '
                       '[ ! -f kit/env.sh ] || . kit/env.sh; '
                       '[ ! -f worker-env.sh ] || . ./worker-env.sh; ')
        return [*self.ssh, self.hosts[i], 'bash -c '+shlex.quote(prefix+cmd)]

    def request(self, i, cmd, data=None, *, timeout=180, enter=True):
        for attempt in range(3):
            try:
                run = sp.run(self.command(i, cmd, enter=enter), input=data or b'', capture_output=True, timeout=timeout)
            except sp.TimeoutExpired:
                raise RuntimeError(f'node {i} timed out after {timeout}s') from None
            # Retrying a non-idempotent command is safe only before it reached the server.
            if run.returncode != 255 or b'Could not resolve hostname' not in run.stderr or attempt == 2:
                break
            time.sleep(2**attempt)
        if run.returncode:
            raise RuntimeError(f'node {i} exited {run.returncode}. '+self.safe_error(run.stderr))
        return run.stdout

    def check_binaries(self):
        """Read-only preflight before each new attempt, including those in a group."""
        sources = {}
        for line in (ROOT/'SHA256SUMS').read_text().splitlines():
            digest, path = line.split('  ',1)
            if path.startswith('src/'):
                sources[path] = digest
        files = ['build/bin/'+key for key in BINARIES]
        def inspect(i):
            script = ('cat .release; for d in runs channels; do '
                      'if test -d "$d" && test -n "$(ls -A "$d")"; then '
                      'echo "Uncollected attempt. Check runs and finish recovery." >&2; exit 1; '
                      'fi; done; ')
            if not i:
                script += 'sha256sum --check --quiet SHA256SUMS; '
            script += 'sha256sum -- '+shlex.join([*sources,*files])
            for attempt in range(3):
                try:
                    rows = self.request(i,script).decode().splitlines()
                    break
                except RuntimeError as exc:
                    if attempt==2 or ('exited 255.' not in str(exc) and 'timed out' not in str(exc)):
                        raise
                    time.sleep(2**attempt)
            require(rows and rows[0] == self.stamp,
                    f'node {i} has a different release. Deploy into a fresh inventory.')
            hashes = {path:h for h,path in (r.split('  ',1) for r in rows[1:])}
            require(all(hashes.get(k)==v for k,v in sources.items()),
                    f'node {i} has different source files')
            require(all(re.fullmatch('[a-f0-9]{64}',hashes.get(k,'')) for k in files),
                    f'node {i} lacks a binary digest')
            return {k:hashes['build/bin/'+k] for k in BINARIES}
        builds = parallel(self.indices,inspect)
        require(all(item == builds[0] for item in builds), 'deployed binaries differ between hosts')
        print(f'BUILD_VERIFIED {len(builds)} hosts, {len(BINARIES)} matching binaries',flush=True)
        return builds[0]

    def deploy(self, prepare, resume=False):
        files = package()
        if prepare:
            print('Ubuntu 24.04 kit selected. Workers will use a temporary helper directory and AppArmor profile.')
        def probe(i):
            row = self.nodes['workers'][i-1] if i else self.nodes['controller']
            cmd = (f'test -w {Path(self.base).parent}; test "$UID" != 0; '
                   'ip -o -4 addr show scope global | awk \'{print $4}\' | cut -d/ -f1 | '
                   f'grep -Fxq {row["host"]} || {{ echo "Check private IP and login order" >&2; exit 1; }}; '
                   'python3 -BS -c "import sys; print(sys.version.split()[0])"; ')
            if prepare and i:
                cmd += 'sudo -n true; '
            cmd += (f'if test ! -e {self.base}; then echo fresh; else test ! -L {self.base}; test -O {self.base}; cd {self.base}; '
                    f'test "$(cat .deployment)" = {self.label}; '
                    'if test -f .release; then cat .release; else echo partial; fi; fi')
            return self.request(i, cmd, enter=False).decode().splitlines()
        probes = parallel(self.indices, probe)
        versions, status = zip(*probes)
        require(len({v.rsplit('.', 1)[0] for v in versions}) == 1 and versions[0].startswith(('3.11.', '3.12.')),
                'use the same CPython 3.11 or 3.12 ABI on every node')
        require(all(s in ('fresh', 'partial', self.stamp) for s in status), 'different release. Use a fresh inventory.')
        require(resume or set(status) == {'fresh'}, 'existing deployment. Use --resume, reuse it, or purge first.')
        print(f'PREFLIGHT controller + {self.n} workers, Python {versions[0]}', flush=True)
        started = time.monotonic()

        def enter(i):
            if status[i] == 'fresh':
                cmd = f'mkdir {self.base}; cd {self.base}; echo {self.label} > .deployment; '
            else:
                cmd = f'test ! -L {self.base}; test -O {self.base}; cd {self.base}; test "$(cat .deployment)" = {self.label}; '
            return (cmd+'exec 8>>deployment.lock; flock -n 8 || { echo "Deployment still busy" >&2; exit 1; }; '
                    'test ! -d runs; '
                    f'if test -f .building; then test "$(cat .building)" = "{self.stamp} {int(prepare)}"; fi; '
                    f'echo "{self.stamp} {int(prepare)}" > .building; ')

        finish = f'echo {self.stamp} > .release'
        if status[0] != self.stamp:
            payload = sp.check_output(['tar','cf','-', '--no-recursion','--', *files], cwd=ROOT)
            kit = ('if test ! -f kit/env.sh; then bash cloudlab/controller-kit.sh >&2; fi; '
                   '. kit/env.sh; ') if prepare else ''
            self.request(0, enter(0)+'tar xf -; sha256sum -c --quiet SHA256SUMS; '+kit+
                         'bash build.sh >&2; '+finish, payload, timeout=3600, enter=False)
            del payload
        print(f'CONTROLLER_READY after {time.monotonic()-started:.1f}s', flush=True)
        pending = [i for i in self.workers if status[i] != self.stamp]
        if pending:
            # Relay only public code and binaries. No host credentials in the transfer.
            with io.BytesIO() as buffer:
                fetch(self, 'tar czf - src cloudlab/worker-kit.sh build/bin build/runtime/python', buffer)
                blob = buffer.getvalue()
            bundle_hash = hashlib.sha256(blob).hexdigest()
            def install(i):
                kit = ''
                if prepare:
                    kit = (f'if test -f .kit-requested; then bash cloudlab/worker-kit.sh {self.label} remove; fi; '
                           f'touch .kit-requested; bash cloudlab/worker-kit.sh {self.label} install >&2; '
                           '. ./worker-env.sh; ')
                cmd = (enter(i)+'cat > worker.tar.gz; '
                       f'echo "{bundle_hash}  worker.tar.gz" | sha256sum -c --quiet -; '
                       'tar xzf worker.tar.gz; unlink worker.tar.gz; '+kit+
                       'command -v newuidmap newgidmap >/dev/null; '
                       'PYTHONPATH=build/runtime/python python3 -BS -c "import confluent_kafka"; '+finish)
                self.request(i, cmd, blob, timeout=1200, enter=False)
                print(f'WORKER_READY {i}', flush=True)
            parallel(pending, install)
        print(f'DEPLOYED {self.n} workers in {time.monotonic()-started:.1f}s total', flush=True)

    def purge(self):
        # The marker and lock prevent removing a different tree or an active session.
        def guard(i):
            script = (f'test -d {self.base} || exit 0; test ! -L {self.base}; test -O {self.base}; cd {self.base}; '
                      f'test "$(cat .deployment)" = {self.label}; exec 9>>deployment.lock; '
                      'flock -n 9 || { echo "Active deployment" >&2; exit 1; }; '
                      'for d in runs channels; do if test -d "$d" && test -n "$(ls -A "$d")"; then '
                      'echo "Collect or clean remaining attempts first" >&2; exit 1; fi; done; ')
            if i:
                script += (f'if test -e .kit-requested; then sudo -n true; '
                           f'if sudo -n test -d /opt/memoven-{self.label}; then '
                           f'sudo -n test -f /opt/memoven-{self.label}/owner-$UID; fi; fi; ')
            return script
        def one(i):
            script = guard(i)
            if i:
                script += (f'if test -e .kit-requested; then '
                           f'bash cloudlab/worker-kit.sh {self.label} remove; fi; ')
            script += f'cd ..; rm -r --one-file-system -- {self.base}'
            self.request(i, script, enter=False)
        # Check every host first, then repeat the guard under the deletion lock.
        parallel(self.indices, lambda i: self.request(i, guard(i), enter=False))
        parallel(self.indices, one)
        print('PURGED dedicated deployment')
