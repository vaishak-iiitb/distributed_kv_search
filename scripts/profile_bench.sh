#!/bin/sh
# Profiles one kv_bench run: CPU per process, disk I/O rate, and `sample`
# stacks of the client and of every server process (macOS only).
#
#   scripts/profile_bench.sh <out-dir> <config> <workload> <threads> [seconds=12] [VAR=value ...]
#
# Example:
#   scripts/profile_bench.sh build-release/prof/sharded-r50-32 sharded r50 32
#   scripts/profile_bench.sh build-release/prof/h1 sharded r50 32 12 KV_CLIENT_SERVER_THREADS=64
#
# Writes into <out-dir>:
#   bench.csv          the kv_bench row (same columns as docs/benchmarks.csv)
#   cpu.txt            per-second CPU% per process type, then the averages
#   io.txt             iostat disk transfers per second during the run
#   *.sample           raw `sample` reports (3 s each, taken mid-run)
#   *.folded, *.svg    folded stacks and flame graphs (scripts/fold_sample.py)
#   categories.md      where each process type's threads spent their time
#
# The numbers from a profiled run are NOT benchmark results: `sample`
# itself costs CPU. Throughput claims come from scripts/run_bench.sh only.
set -u
[ "$#" -ge 4 ] || { echo "usage: $0 <out-dir> <config> <workload> <threads> [seconds] [VAR=value ...]" >&2; exit 2; }
OUT=$1; CONFIG=$2; WORKLOAD=$3; THREADS=$4
SECS=${5:-12}
[ "$#" -ge 5 ] && shift 5 || shift 4
ROOT=$(cd "$(dirname "$0")/.." && pwd)
BIN=$ROOT/build-release
mkdir -p "$OUT" || exit 2
OUT=$(cd "$OUT" && pwd)

cmake -S "$ROOT" -B "$BIN" -DCMAKE_BUILD_TYPE=Release >/dev/null || exit 2
cmake --build "$BIN" -j8 --target kv_bench >/dev/null || exit 2

rm -f "$OUT"/*.sample "$OUT/bench.csv"
env "$@" KV_PROFILE=1 "$BIN/kv_bench" --config "$CONFIG" --workload "$WORKLOAD" --dist uniform \
    --threads "$THREADS" --seconds "$SECS" --warmup 2 --seed 1 --run 1 \
    --bin "$BIN" --work "$BIN/prof-work" --csv "$OUT/bench.csv" >"$OUT/bench.log" 2>&1 &
BENCH=$!

# Wait for the cluster to come up and warm-up to pass: the servers exist and
# the bench has been running for a few seconds.
sleep 6

# Disk transfers per second, one line per second, for the middle of the run.
iostat -d -w 1 -c 5 >"$OUT/io.txt" 2>&1 &
IOSTAT=$!

# CPU% per process type, once a second for 5 s.
: >"$OUT/cpu.txt"
i=0
while [ $i -lt 5 ]; do
    ps -A -o pcpu=,comm= | awk '
        { cmd=$2; sub(".*/", "", cmd) }
        cmd ~ /^(kv_bench|kv_shard_server|kv_metadata_server)$/ { cpu[cmd]+=$1; n[cmd]++ }
        END { for (c in cpu) printf "%s %d processes %.0f%%\n", c, n[c], cpu[c] }' >>"$OUT/cpu.txt"
    echo "--" >>"$OUT/cpu.txt"
    sleep 1
    i=$((i + 1))
done

# 3 s of stacks from the client and from every server process, all at once.
for pid in $BENCH $(pgrep -P $BENCH); do
    name=$(ps -o comm= -p "$pid" | sed 's#.*/##')
    sample "$pid" 3 -file "$OUT/$name-$pid.sample" >/dev/null 2>&1 &
done
wait_for_samples() { while pgrep -x sample >/dev/null; do sleep 0.5; done; }
wait_for_samples
wait $IOSTAT 2>/dev/null
wait $BENCH
RC=$?

# Averages per process type over the 5 CPU snapshots.
awk '$1 != "--" { s[$1]+=$4+0; k[$1]++ } END { print "average CPU% (100 = one core):"; for (c in s) printf "  %s %.0f%%\n", c, s[c]/k[c] }' \
    "$OUT/cpu.txt" >>"$OUT/cpu.txt"

# Fold: one label per process (to tell the busiest server, usually a leader,
# from the rest), then one per process type with all its files summed.
args=""
for f in "$OUT"/*.sample; do
    [ -e "$f" ] || continue
    label=$(basename "$f" .sample)
    args="$args $label=$f"
done
for type in kv_bench kv_shard_server kv_metadata_server; do
    files=$(ls "$OUT"/$type-*.sample 2>/dev/null | tr '\n' ',' | sed 's/,$//')
    [ -n "$files" ] && args="$args ALL-$type=$files"
done
# shellcheck disable=SC2086
python3 "$ROOT/scripts/fold_sample.py" "$OUT" $args >"$OUT/categories.md"
echo "bench exit $RC; results in $OUT"
tail -n 4 "$OUT/cpu.txt"
exit $RC
