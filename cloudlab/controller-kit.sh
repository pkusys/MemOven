#!/bin/bash
# Optional unprivileged build kit for stock Ubuntu 24.04 CloudLab nodes.
set -euo pipefail
umask 077
. /etc/os-release
[[ "$ID" == ubuntu && "$VERSION_ID" == 24.04 && $(uname -m) == x86_64 && $UID -ne 0 ]]
mkdir -p kit/{lists/partial,cache/archives/partial,pkgs,empty,root}
cd kit
cat > apt.conf <<EOF
Dir::Etc::Parts "$PWD/empty";
Dir::Etc::main "$PWD/empty/none";
Dir::Etc::sourcelist "$PWD/ubuntu.list";
Dir::Etc::sourceparts "$PWD/empty";
Dir::State::lists "$PWD/lists";
Dir::Cache "$PWD/cache";
Dir::Log "$PWD";
Acquire::Languages "none";
Acquire::Retries "2";
EOF
for suite in noble noble-updates; do
    echo "deb [signed-by=/usr/share/keyrings/ubuntu-archive-keyring.gpg] https://archive.ubuntu.com/ubuntu $suite main universe"
done > ubuntu.list
export APT_CONFIG="$PWD/apt.conf"
(
    cd pkgs
    apt-get -qq update
    apt-get download libssl-dev zlib1g-dev libseccomp-dev pkgconf pkgconf-bin libpkgconf3 openjdk-17-jre-headless
    for pkg in *.deb; do dpkg-deb -x "$pkg" ../root; done
)
python3 -BS - <<'PY'
from pathlib import Path
base = Path('root').resolve()
for f in (base/'usr/lib/jvm').rglob('*'):
    if f.is_symlink():
        target = str(f.readlink())
        if target.startswith('/etc/java-17-openjdk/'):
            dest = base/target[1:]
            if not dest.is_file():
                raise FileNotFoundError(dest)
            f.unlink()
            f.symlink_to(dest)
PY
cat > env.sh <<'EOF'
root="$PWD/kit/root"
lib=$root/usr/lib/x86_64-linux-gnu
export PATH="$root/usr/lib/jvm/java-17-openjdk-amd64/bin:$root/usr/bin:$PATH"
export CPATH="$root/usr/include:$root/usr/include/x86_64-linux-gnu" LIBRARY_PATH="$lib"
export LD_LIBRARY_PATH="$lib" PKG_CONFIG_LIBDIR="$lib/pkgconfig" PKG_CONFIG_SYSROOT_DIR="$root"
EOF
