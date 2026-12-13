#!/bin/sh
# Phase 5, M2: the experiments behind docs/phase5/sharding-scaling.md.
#
#   scripts/m2_experiments.sh [runs=3] [seconds=10]
#
# Each cell is one kv_bench run (Release build, uniform keys), named
# "<config> <workload> t<threads> [knob]". The knobs each test one hypothesis:
#   (none)                        baseline
#   pool64 = KV_CLIENT_SERVER_THREADS=64   H1: the 4-thread client pool queues requests
#            (removed in M3d: ClientServer now has a thread per connection)
#   oneshot = KV_BENCH_ONE_SHOT=1          M3d: a new client connection per request, as before M3d
#   nofsync = KV_UNSAFE_NO_FSYNC=1         H2/H7: fsync time, shared disk (benchmark-only ablation)
# The CSV's rejected_per_write column tests H6 (reordered AppendEntries).
# Cells are interleaved run by run. Rows go to build-release/m2-<stamp>.csv
# and are summarised by scripts/m2_table.py into docs/phase5/m2-results.md.
set -u
cd "$(dirname "$0")/.." || exit 2
RUNS=${1:-3}
SECS=${2:-10}
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release >/dev/null || exit 2
cmake --build build-release -j8 --target kv_bench >/dev/null || exit 2
STAMP=$(date -u +%Y%m%dT%H%M%S)
CSV=build-release/m2-$STAMP.csv
LOG=build-release/m2-$STAMP.log
one() { # label config workload threads env
    env $5 build-release/kv_bench --config "$2" --workload "$3" --dist uniform --threads "$4" \
        --seconds "$SECS" --warmup 2 --seed "$run" --run "$run" --bin build-release \
        --work build-release/m2-work --csv "$CSV.tmp" >>"$LOG" 2>&1 || echo "FAILED: $*" | tee -a "$LOG"
    # prefix the row with the cell label
    if [ -f "$CSV.tmp" ]; then
        [ -f "$CSV" ] || head -1 "$CSV.tmp" | sed 's/^/label,/' >"$CSV"
        tail -1 "$CSV.tmp" | sed "s/^/$1,/" >>"$CSV"
        rm -f "$CSV.tmp"
    fi
    tail -1 "$LOG"
}
run=1
while [ $run -le "$RUNS" ]; do
    one "raft3 r0 t8" raft3 r0 8 KV_BENCH=1
    for cfg in raft3 sharded; do
        for w in r0 r50; do
            one "$cfg $w t32" $cfg $w 32 KV_BENCH=1
            one "$cfg $w t32 oneshot" $cfg $w 32 KV_BENCH_ONE_SHOT=1
            one "$cfg $w t32 nofsync" $cfg $w 32 KV_UNSAFE_NO_FSYNC=1
        done
    done
    run=$((run + 1))
done
echo "rows in $CSV"
