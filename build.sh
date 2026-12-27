#!/bin/bash
set -euo pipefail
umask 077
cd "$(dirname "$0")"
here=$(pwd -P)
out=build
mkdir -p "$out"/{bin,tmp,downloads,cache,home}
out=$(cd "$out" && pwd -P)
export TMPDIR="$out/tmp" HOME="$out/home" PYTHONDONTWRITEBYTECODE=1
bin=$out/bin
src=$here/src
cxx=(g++ -std=c++17 -Wall -Wextra -O3 -I"$src" -pthread)
compile(){
    "${cxx[@]}" "$src/controller.cpp" "$src/plan.cpp" -o "$bin/control"
    "${cxx[@]}" "$src/check.cpp" -o "$bin/check"
    "${cxx[@]}" -static "$src/tile_cache.cpp" -Wl,--wrap=uncompress "$src/guest.cpp" "$src/workload.cpp" -lcrypto -lz -ldl -o "$bin/guest"
    strip "$bin/guest"
}
deps(){
    cd "$out"
    while read -r sha url; do
        file="downloads/$sha"
        if [[ ! -f $file ]]; then
            [[ ${OFFLINE:-0} == 0 ]] || { echo "Missing $file" >&2; exit 1; }
            curl -q -fsSL --connect-timeout 25 --max-time 900 --speed-limit 8192 --speed-time 50 --proto "=https" --retry 3 "https://$url" -o "$file.part"
            echo "$sha  $file.part" | sha256sum -c -
            mv "$file.part" "$file"
        fi
        echo "$sha  $file" | sha256sum -c -
        case "$url" in
          *containerd*linux-amd64.tar.gz) tar xzf "$file" bin/containerd-shim-runc-v2 ;;
          *rootlesskit*) tar xzf "$file" -C bin rootlesskit ;;
          *) tar xzf "$file" ;;
        esac
    done < "$here/config/sources"
    export PATH="$out/go/bin:$PATH" GOENV=off GOTELEMETRY=off GOPROXY=off GOTOOLCHAIN=local GOMAXPROCS=8 CGO_ENABLED=0
    export GOCACHE="$out/cache" GOPATH="$out/deps" GOTMPDIR="$TMPDIR"
    (cd containerd-2.4.3
      go build -buildvcs=false -mod=vendor -trimpath -ldflags='-s -w' -o "$bin/helper" "$src/helper.go"
      go build -buildvcs=false -mod=vendor -trimpath -ldflags='-s -w -X github.com/containerd/containerd/v2/version.Version=v2.4.3 -X github.com/containerd/containerd/v2/version.Revision=4c315d1b6e22360ebab31214e9e4302f503988df' -o "$bin/containerd" ./cmd/containerd)
    (cd runc-1.6.0
      CGO_ENABLED=1 go build -buildvcs=false -mod=vendor -trimpath -tags 'urfave_cli_no_template godbus_no_tcp netgo osusergo' \
        -ldflags '-s -w -X main.gitCommit=8445dfbfd07c1253fbe1264277655037e62bb1d6 -extldflags -static' -o "$bin/runc" .)
}
compile
deps
cd "$here"
flags=()
[[ ${OFFLINE:-0} != 1 ]] || flags+=(--offline)
"${PYTHON:-python3}" -BS "$src/deps.py" "$out/runtime" "${flags[@]}"
