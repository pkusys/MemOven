#!/bin/bash
# One delegated scope and private containerd per worker.
set -euo pipefail
umask 077
script=$(realpath "${BASH_SOURCE[0]}")
stage=$1
shift
if [[ $stage == launch ]]; then
    mask=$1 run=$2 worker=$3 root=$4 bin=$5
    shift 5
    [[ $run =~ ^[A-Za-z0-9_-]{1,64}$ && $worker =~ ^([1-9]|1[0-6])$ && $1 == -- ]]
    shift
    [[ $# -gt 0 && $bin == /* && $root == /* && $UID -ne 0 ]]
    export MEMOVEN_BIN="$(realpath "$bin")"
    export MEMOVEN_NS=memoven-$run-w$worker OVEN_HARD=$((30517*1048576)) OVEN_QUOTA_US=5000
    for name in helper guest containerd containerd-shim-runc-v2 rootlesskit runc; do
        test -x "$MEMOVEN_BIN/$name"
    done
    mkdir -p "$root"
    cd "$root"
    mkdir rootfs home tmp xdg cache run fifo
    cp "$MEMOVEN_BIN/guest" rootfs/guest
    ulimit -n 32768
    exec systemd-run --user --quiet --scope --collect --unit="$MEMOVEN_NS.scope" \
        -p RuntimeMaxSec="$MEMOVEN_SCOPE_SECONDS" -p MemoryMax="$OVEN_HARD" -p TasksMax=8192 -p Delegate=yes \
        taskset -c "$mask" bash "$script" scoped "$@"
fi

if [[ $stage == scoped ]]; then
    IFS= read -r scope < /proc/self/cgroup
    [[ $scope == 0::/user.slice/user-"$UID".slice/user@"$UID".service/* && ${scope##*/} == "$MEMOVEN_NS.scope" ]]
    own=/sys/fs/cgroup${scope#0::}
    grep -qw cpu "$own/cgroup.controllers"
    [[ $(cat "$own/memory.max") == "$OVEN_HARD" ]]
    mkdir "$own/oven-runtime"
    echo "$$" > "$own/oven-runtime/cgroup.procs"
    echo +cpu > "$own/cgroup.subtree_control"
    test -f "$own/oven-runtime/cpu.max"
    export HOME=$PWD/home TMPDIR=$PWD/tmp XDG_RUNTIME_DIR=$PWD/xdg XDG_CACHE_HOME=$PWD/cache
    export PATH="$MEMOVEN_BIN:$PATH" GOMAXPROCS=4 PYTHONDONTWRITEBYTECODE=1
    unset DBUS_SESSION_BUS_ADDRESS SSH_AUTH_SOCK
    rc=0
    "${MEMOVEN_ROOTLESSKIT:-$MEMOVEN_BIN/rootlesskit}" --state-dir="$PWD/rk" --net=host --propagation=rprivate \
        bash "$script" inner "$@" || rc=$?
    {
        echo "SCOPE_LIMIT $(cat "$own/memory.max")"
        if [[ -r $own/memory.peak ]]; then
            echo "SCOPE_PEAK $(cat "$own/memory.peak")"
        else
            echo "SCOPE_PEAK unavailable"
        fi
        awk '{print "SCOPE_EVENT",$1,$2}' "$own/memory.events"
        awk '{print "SCOPE_CPU",$1,$2}' "$own/cpu.stat"
        for file in "$own"/m*/cgroup.procs; do
            if [[ -f $file && -n $(cat "$file") ]]; then
                echo "RESIDUAL $file"
                rc=1
            fi
        done
        echo "SCOPE_EXIT $rc"
    } > scope.log
    awk '/^oom/ && $2 != 0 {exit 1}' "$own/memory.events"
    exit "$rc"
fi

[[ $stage == inner && $UID == 0 ]]
mount -n --bind "$PWD/run" /run
mount -n --bind "$PWD/tmp" /tmp
cat > config.toml <<'TOML'
version = 4
root = "/run/data"
state = "/run/state"
temp = "/run/temp"
disabled_plugins = ["io.containerd.internal.v1.opt","io.containerd.grpc.v1.cri","io.containerd.cri.v1.runtime","io.containerd.cri.v1.images","io.containerd.nri.v1.nri","io.containerd.snapshotter.v1.overlayfs","io.containerd.snapshotter.v1.btrfs","io.containerd.snapshotter.v1.erofs","io.containerd.snapshotter.v1.zfs"]
imports = []
[plugins.'io.containerd.server.v1.grpc']
  address = "/run/memoven.sock"
TOML
socket=/run/memoven.sock
"$MEMOVEN_BIN/helper" --private-daemon > daemon.log 2>&1 &
daemon=$!
stop_daemon() {
    kill "$daemon" 2>/dev/null || :
    wait "$daemon" || :
}
trap stop_daemon EXIT
for i in {1..500}; do
    [[ ! -S $socket ]] || break
    kill -0 "$daemon" || { cat daemon.log; exit 1; }
    sleep .02
done
[[ -S $socket ]]
grep -Fxq 'OVEN_RUNTIME private-empty-session key-syscalls-denied' daemon.log
export OVEN_ISOLATED_DAEMON=1
"$@"
