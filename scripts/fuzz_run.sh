#!/usr/bin/env bash
# Phase 5 (M6). Builds the libFuzzer targets and fuzzes each one.
#
#   scripts/fuzz_run.sh <seconds per target> [parallel jobs] [target...]
#
# Needs clang with libFuzzer (Linux). On macOS run it in fuzz/Dockerfile:
#   docker run --rm -v "$PWD":/src -v kvfuzz-work:/work -w /src kv-fuzz \
#       scripts/fuzz_run.sh 1800 4
#
# Each target starts from fuzz/corpus/<target> plus its working corpus in
# $FUZZ_WORK (default /work, else build-fuzz/work) and writes:
#   fuzz/runs/<stamp>/<target>.log    libFuzzer output (-print_final_stats)
#   fuzz/artifacts/<target>/          crashing inputs, if any
# Exit 0 if no target crashed, 1 otherwise. scripts/fuzz_table.py turns a
# run directory into the table in docs/fuzzing.md.
set -u
secs=${1:?seconds per target}
jobs=${2:-4}
shift 2 2>/dev/null || shift $#
all="fuzz_rpc_frame fuzz_command fuzz_shard_map fuzz_client_line fuzz_snapshot_manifest fuzz_log_replay fuzz_wal_recover fuzz_sstable_read"
targets=${*:-$all}

root=$(cd "$(dirname "$0")/.." && pwd)
work=${FUZZ_WORK:-$([ -d /work ] && echo /work || echo "$root/build-fuzz/work")}
build=$work/build
stamp=$(date -u +%Y%m%dT%H%M%S)
runs=$root/fuzz/runs/$stamp
mkdir -p "$build" "$runs"

cxx=${CXX:-clang++}
cmake -S "$root" -B "$build" -DKV_FUZZ=ON -DCMAKE_CXX_COMPILER="$cxx" \
      -DCMAKE_BUILD_TYPE=RelWithDebInfo >/dev/null || exit 2
# shellcheck disable=SC2086
cmake --build "$build" -j"$(nproc)" --target $targets >"$runs/build.log" 2>&1 || {
    tail -40 "$runs/build.log"; exit 2; }

{
    echo "secs=$secs"
    echo "compiler=$($cxx --version | head -1)"
    echo "commit=$(git -C "$root" rev-parse --short HEAD 2>/dev/null || echo unknown)"
    if git -C "$root" rev-parse HEAD >/dev/null 2>&1; then
        echo "dirty=$(git -C "$root" status --porcelain -- src fuzz | grep -c .)"
    else
        echo "dirty=unknown"
    fi
} >"$runs/meta.txt"

# The targets test what is in the files, not durability: skip the Raft
# log's fsyncs (otherwise fuzz_log_replay runs ~250 inputs/s).
export KV_UNSAFE_NO_FSYNC=1

run_one() {
    local t=$1
    mkdir -p "$work/corpus/$t" "$root/fuzz/artifacts/$t"
    # -rss_limit_mb also caps a single malloc: a decoder that trusts a
    # length field and allocates gigabytes is reported as a crash.
    "$build/$t" "$work/corpus/$t" "$root/fuzz/corpus/$t" \
        -max_total_time="$secs" -rss_limit_mb=768 -timeout=10 \
        -print_final_stats=1 -artifact_prefix="$root/fuzz/artifacts/$t/" \
        >"$runs/$t.log" 2>&1
    echo "$t exit=$?" >>"$runs/exits.txt"
}

running=0
for t in $targets; do
    run_one "$t" &
    running=$((running + 1))
    if [ "$running" -ge "$jobs" ]; then wait -n; running=$((running - 1)); fi
done
wait
sort "$runs/exits.txt"
echo "run dir: fuzz/runs/$stamp"
! grep -qv "exit=0" "$runs/exits.txt"
