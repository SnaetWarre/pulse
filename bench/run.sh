#!/bin/sh
# Builds pulse.zset with the benchmark in a fresh temporary package and runs it.
set -e
root=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir "$tmp/src"
cp "$root/src/zset.blood" "$root/src/dict.blood" "$tmp/src/"
cp "$root/bench/zset_bench.blood" "$tmp/src/zset_bench.blood"
cat > "$tmp/package.blood" <<'PKG'
Package {
    name: "pulse.bench"
    version: "0.1.0"
    src: "src"
    entry: "pulse.bench.main"
}
PKG
cd "$tmp"
blood run --release -- "$@"
