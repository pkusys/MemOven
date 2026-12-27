"""Install a hash-locked Kafka broker and Python module into an isolated tree."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zipfile


def digest(path, algo):
    with path.open('rb') as f:
        return hashlib.file_digest(f, algo).hexdigest()


def locked():
    abi = 'client%d%d' % sys.version_info[:2]
    entries = json.loads(Path(__file__).with_name('kafka.lock.json').read_text())
    if abi not in entries or sys.implementation.name != 'cpython' or platform.machine() != 'x86_64':
        raise SystemExit('need CPython 3.11 or 3.12, Linux x86_64, glibc >= 2.28')
    return {'kafka': entries['kafka'], 'client': entries[abi]}


def verify(root):
    """Check both the inventory and the exact class path before launching Java."""
    expected = locked()
    index = root / 'installed.json'
    if digest(index, 'sha256') != expected['client']['installed_sha256']:
        raise ValueError('undeclared dependency inventory')
    files = json.loads(index.read_text())
    found = {str(p.relative_to(root)) for folder in ('kafka', 'python')
             for p in (root / folder).rglob('*') if p.is_file() and '__pycache__' not in p.parts}
    if found != set(files):
        raise ValueError('missing or unexpected dependency')
    for name, sha in files.items():
        path = root / name
        if path.is_symlink() or path.resolve() != path or digest(path, 'sha256') != sha:
            raise ValueError('unexpected dependency ' + name)
    return expected


def install(root, offline):
    lock = locked()
    cache = root / 'downloads'
    cache.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        stage = Path(tmp)
        for name, entry in lock.items():
            url = entry['url']
            path = cache / url.rsplit('/', 1)[1]
            if not path.is_file():
                if offline:
                    raise FileNotFoundError(path)
                part = path.with_name(path.name + '.part')
                options = ['curl', '-q', '-fsSL', '--proto', '=https', '--retry', '2', '--connect-timeout', '25',
                           '--max-time', '900', '--speed-limit', '8192', '--speed-time', '50', url, '-o', part]
                if part.is_file():
                    # Some archive mirrors do not support byte ranges.
                    if subprocess.run(options + ['-C', '-']).returncode:
                        subprocess.run(options, check=True)
                else:
                    subprocess.run(options, check=True)
            else:
                part = path
            algo = 'sha512' if name == 'kafka' else 'sha256'
            if digest(part, algo) != entry[algo]:
                if part != path:
                    part.unlink()
                raise ValueError('digest mismatch ' + path.name)
            if part != path:
                part.replace(path)
            if name == 'kafka':
                # Use the distribution's class path directly. No service install.
                libs = stage / 'kafka/libs'
                libs.mkdir(parents=True)
                with tarfile.open(path) as tar:
                    for member in tar:
                        if member.isfile() and Path(member.name).parent.name == 'libs' and member.name.endswith('.jar'):
                            with tar.extractfile(member) as src, (libs / Path(member.name).name).open('xb') as dst:
                                shutil.copyfileobj(src, dst)
            else:
                with zipfile.ZipFile(path) as z:
                    z.extractall(stage / 'python')
        subprocess.run([sys.executable, '-BS', '-c',
                        'import sys; sys.path.insert(0,sys.argv[1]); import confluent_kafka as c; print(c.version(), c.libversion())',
                        str(stage / 'python')], check=True)
        manifest = {str(p.relative_to(stage)): digest(p, 'sha256')
                    for p in sorted(stage.rglob('*')) if p.is_file()}
        content = json.dumps(manifest, indent=2) + '\n'
        if hashlib.sha256(content.encode()).hexdigest() != lock['client']['installed_sha256']:
            raise ValueError('archive file inventory changed')
        if (root / 'installed.json').exists():
            if json.loads((root / 'installed.json').read_text()) != manifest:
                raise ValueError('different installation, use a fresh directory')
            for key, sha in manifest.items():
                if digest(root / key, 'sha256') != sha:
                    raise ValueError('corrupt dependency ' + key)
        else:
            for name in ('python', 'kafka'):
                (stage / name).rename(root / name)
            (root / 'installed.json').write_text(content)
        verify(root)
        print('verified', len(manifest), 'files at', root)


if __name__ == '__main__':
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root', type=Path)
    parser.add_argument('--offline', action='store_true')
    args = parser.parse_args()
    install(args.root.resolve(), args.offline)
