#!/bin/sh
# Phase 5, M4: what F_FULLFSYNC costs on macOS (docs/phase5/durability.md).
#
#   scripts/fullfsync_cost.sh [runs=3] [seconds=10]
#
# raft3, write-heavy (r0) and mixed (r50), 8 and 32 client threads, each with
# the default sync (F_FULLFSYNC) and with KV_FSYNC_MODE=plain (plain fsync,
# the pre-M4 behaviour; the servers kv_bench starts inherit it). Cells interleaved run by run. Rows go to
# build-release/fullfsync-<stamp>.csv in the m2_experiments.sh format, so
# scripts/m2_table.py summarises them.
set -u
cd "$(dirname "$0")/.." || exit 2
RUNS=${1:-3}
SECS=${2:-10}
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release >/dev/null || exit 2
cmake --build build-release -j8 --target kv_bench kv_shard_server kv_metadata_server kv_admin >/dev/null || exit 2
STAMP=$(date -u +%Y%m%dT%H%M%S)
CSV=build-release/fullfsync-$STAMP.csv
LOG=build-release/fullfsync-$STAMP.log
one() { # label config workload threads env
    env $5 build-release/kv_bench --config "$2" --workload "$3" --dist uniform --threads "$4" \
        --seconds "$SECS" --warmup 2 --seed "$run" --run "$run" --bin build-release \
        --work build-release/fullfsync-work --csv "$CSV.tmp" >>"$LOG" 2>&1 || echo "FAILED: $*" | tee -a "$LOG"
    if [ -f "$CSV.tmp" ]; then
        [ -f "$CSV" ] || head -1 "$CSV.tmp" | sed 's/^/label,/' >"$CSV"
        tail -1 "$CSV.tmp" | sed "s/^/$1,/" >>"$CSV"
        rm -f "$CSV.tmp"
    fi
    tail -1 "$LOG"
}
run=1
while [ $run -le "$RUNS" ]; do
    for w in r0 r50; do
        for t in 8 32; do
            one "raft3 $w t$t fullfsync" raft3 $w $t KV_BENCH=1
            one "raft3 $w t$t plain" raft3 $w $t KV_FSYNC_MODE=plain
        done
    done
    run=$((run + 1))
done
echo "rows in $CSV"
