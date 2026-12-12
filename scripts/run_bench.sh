#!/bin/sh
# Runs the Step 9 benchmark matrix and writes docs/benchmarks.csv, then
# renders docs/benchmarks.md from it (scripts/render_bench.py).
#
#   scripts/run_bench.sh [runs=5] [seconds=10] [threads=8]   (scaling cells use 4x threads)
#
# Builds a Release tree in build-release/ first. Every row of the CSV comes
# from one kv_bench run; nothing is typed by hand. The CSV is written to
# build-release/bench-<timestamp>.csv while running and copied to
# docs/benchmarks.csv only when the whole matrix has finished, so an
# interrupted campaign never replaces the committed results.
#
# Matrix (each cell `runs` times, cells interleaved run by run so that slow
# drift of the machine spreads over all cells instead of hitting one):
#   engine, raft3, raft5, sharded  x  r100, r50, r0  x  uniform, zipf
#   inproc-readindex, inproc-local x  r100 uniform          (ReadIndex cost)
#   raft3 r0 uniform with KV_UNSAFE_NO_FSYNC=1               (fsync ablation)
#   raft3, sharded r50 uniform with 4x the threads           (does sharding scale?)
#
# Run it on an otherwise idle machine: other load shows up in the numbers.
set -u
cd "$(dirname "$0")/.." || exit 2
ROOT=$(pwd)
RUNS=${1:-5}
SECONDS_PER_RUN=${2:-10}
THREADS=${3:-8}
SCALE_THREADS=$((THREADS * 4))
WARMUP=2

cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release >/dev/null || exit 2
cmake --build build-release -j8 --target kv_bench >/dev/null || exit 2

STAMP=$(date -u +%Y%m%dT%H%M%S)
CSV="$ROOT/build-release/bench-$STAMP.csv"
WORK="$ROOT/build-release/bench-work"
LOG="$ROOT/build-release/bench-$STAMP.log"
FAILED=0

one() { # config workload dist run threads [env assignment]
    envset=${6:-KV_BENCH=1}  # KV_BENCH=1 is a harmless placeholder for env
    env "$envset" "$ROOT/build-release/kv_bench" --config "$1" --workload "$2" --dist "$3" --run "$4" \
        --threads "$5" --seconds "$SECONDS_PER_RUN" --warmup "$WARMUP" --seed "$4" \
        --bin "$ROOT/build-release" --work "$WORK" --csv "$CSV" >>"$LOG" 2>&1
    rc=$?
    if [ $rc -ne 0 ]; then
        FAILED=$((FAILED + 1))
        echo "FAILED (exit $rc): $*" | tee -a "$LOG"
    fi
    tail -1 "$LOG"
}

run=1
while [ $run -le "$RUNS" ]; do
    for config in engine raft3 raft5 sharded; do
        for workload in r100 r50 r0; do
            for dist in uniform zipf; do
                one $config $workload $dist $run "$THREADS"
            done
        done
    done
    one inproc-readindex r100 uniform $run "$THREADS"
    one inproc-local r100 uniform $run "$THREADS"
    one raft3 r0 uniform $run "$THREADS" KV_UNSAFE_NO_FSYNC=1
    one raft3 r50 uniform $run "$SCALE_THREADS"
    one sharded r50 uniform $run "$SCALE_THREADS"
    run=$((run + 1))
done

if [ "$FAILED" -ne 0 ]; then
    echo "$FAILED run(s) failed; results left in $CSV, docs/ not updated" >&2
    exit 1
fi
cp "$CSV" docs/benchmarks.csv
python3 scripts/render_bench.py docs/benchmarks.csv docs/benchmarks.md docs/benchmarks || exit 1
echo "wrote docs/benchmarks.csv, docs/benchmarks.md"
