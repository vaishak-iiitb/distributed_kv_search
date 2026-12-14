#!/bin/sh
# Phase 5 (M5) evidence: restart time and disk use as writes accumulate,
# before snapshots and with them, plus write latency with snapshots on/off.
#
#   scripts/bench_restart.sh <before-commit> <runs> <n1> [n2 ...]
#
# For each tree (<before-commit>, built in a throwaway worktree, and HEAD)
# and each n: one node writes n keys (100-byte values) with fsync off
# (KV_UNSAFE_NO_FSYNC=1: only the setup is fast, the files are the same),
# then is restarted <runs> times; each restart is timed from construction
# to the first read served through the leader. On HEAD, write latency is
# also measured over max(n) writes with snapshots on (the default,
# every 10,000 entries) and off (KV_SNAPSHOT_THRESHOLD=0).
#
# Writes docs/phase5/m5/restart-<UTC timestamp>.csv and renders
# docs/phase5/m5/restart.md from it (scripts/restart_table.py).
set -eu
[ "$#" -ge 3 ] || { echo "usage: $0 <before-commit> <runs> <n1> [n2 ...]" >&2; exit 2; }
BEFORE=$1; RUNS=$2; shift 2
REPO=$(cd "$(dirname "$0")/.." && pwd)
OUT=$REPO/docs/phase5/m5
mkdir -p "$OUT"
CSV=$OUT/restart-$(date -u +%Y%m%dT%H%M%S).csv
SCRATCH=$(mktemp -d "${TMPDIR:-/tmp}/restart-bench.XXXXXX")
WT=$SCRATCH/before
cleanup() { git -C "$REPO" worktree remove --force "$WT" >/dev/null 2>&1 || true; rm -rf "$SCRATCH"; }
trap cleanup EXIT INT TERM

build() {  # <source tree> <build dir>
    cmake -S "$1" -B "$2" -DCMAKE_BUILD_TYPE=Release >/dev/null
    cmake --build "$2" -j8 --target restart_bench >/dev/null
}

git -C "$REPO" worktree add --detach -q "$WT" "$BEFORE"
cp "$REPO/bench/restart_bench.cpp" "$WT/bench/"
cat >> "$WT/CMakeLists.txt" <<'EOF'
add_executable(restart_bench bench/restart_bench.cpp)
target_link_libraries(restart_bench PRIVATE raft)
EOF
build "$WT" "$WT/build-rb"
build "$REPO" "$REPO/build-release"

HEAD_COMMIT=$(git -C "$REPO" rev-parse --short HEAD)
BEFORE_COMMIT=$(git -C "$REPO" rev-parse --short "$BEFORE")
echo "kind,tree,commit,writes,disk_kb,run,restart_ms,entries_applied,p50_ms,p99_ms,p999_ms,max_ms" > "$CSV"

for tree in before after; do
    if [ "$tree" = before ]; then BIN=$WT/build-rb/restart_bench; C=$BEFORE_COMMIT; else BIN=$REPO/build-release/restart_bench; C=$HEAD_COMMIT; fi
    for n in "$@"; do
        D=$SCRATCH/data
        rm -rf "$D"; mkdir -p "$D"
        KV_UNSAFE_NO_FSYNC=1 "$BIN" write "$D" "$n" 2>/dev/null
        kb=$(du -sk "$D" | cut -f1)
        r=1
        while [ "$r" -le "$RUNS" ]; do
            line=$(KV_FSYNC_MODE=plain "$BIN" restart "$D" 2>/dev/null)
            ms=$(echo "$line" | sed -n 's/.*restart_ms=\([0-9.]*\).*/\1/p')
            ap=$(echo "$line" | sed -n 's/.*entries_applied=\([0-9]*\).*/\1/p')
            echo "restart,$tree,$C,$n,$kb,$r,$ms,$ap,,,," >> "$CSV"
            echo "$tree n=$n run $r: $line disk_kb=$kb"
            r=$((r + 1))
        done
    done
done

MAXN=0
for n in "$@"; do [ "$n" -gt "$MAXN" ] && MAXN=$n; done
for mode in on off; do
    r=1
    while [ "$r" -le "$RUNS" ]; do
        D=$SCRATCH/lat; rm -rf "$D"; mkdir -p "$D"
        if [ "$mode" = off ]; then
            line=$(KV_FSYNC_MODE=plain KV_SNAPSHOT_THRESHOLD=0 "$REPO/build-release/restart_bench" latency "$D" "$MAXN" 2>/dev/null)
        else
            line=$(KV_FSYNC_MODE=plain "$REPO/build-release/restart_bench" latency "$D" "$MAXN" 2>/dev/null)
        fi
        v() { echo "$line" | sed -n "s/.*$1=\([0-9.]*\).*/\1/p"; }
        echo "latency,snapshots-$mode,$HEAD_COMMIT,$MAXN,,$r,,,$(v p50_ms),$(v p99_ms),$(v p999_ms),$(v max_ms)" >> "$CSV"
        echo "latency snapshots $mode run $r: $line"
        r=$((r + 1))
    done
done

python3 "$REPO/scripts/restart_table.py" "$CSV" > "$OUT/restart.md"
echo "wrote $CSV and $OUT/restart.md"
