#!/bin/sh
# Runs the chaos suite once and appends one row per test to docs/chaos-results.md.
#
#   scripts/run_chaos.sh <seed> <duration_s> [network_partition|node_kill|all]
#
# Builds the chaos binaries in build/, then runs each with the given seed.
# Every run keeps its history, fault log and summary in
# build/chaos-runs/<test>-<seed>-<timestamp>/ (history.txt can be re-checked
# with build/linearizability_checker). The row records the commit, the seed
# and the checker's verdict, copied from the run's summary.txt.
#
# Exit: 0 all linearizable, 1 a violation, 2 setup problem, 3 no verdict.
set -u
[ "$#" -ge 2 ] || { echo "usage: $0 <seed> <duration_s> [network_partition|node_kill|all]" >&2; exit 2; }
SEED=$1
DURATION=$2
WHICH=${3:-all}
REPO=$(cd "$(dirname "$0")/.." && pwd)
BUILD=$REPO/build
DOC=$REPO/docs/chaos-results.md

cmake -S "$REPO" -B "$BUILD" >/dev/null && cmake --build "$BUILD" -j8 --target network_partition node_kill \
    linearizability_checker >/dev/null || { echo "build failed" >&2; exit 2; }

if [ ! -f "$DOC" ]; then
    cat > "$DOC" <<'HDR'
# Chaos results

Appended by `scripts/run_chaos.sh`, one row per run, from each run's
`summary.txt`. See [chaos.md](chaos.md) for what the tests do and what a
verdict does and does not mean.

| date (UTC) | commit | tree | test | seed | seconds | faults | ops | ambiguous | verdict | exit |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
HDR
fi

COMMIT=$(git -C "$REPO" rev-parse --short HEAD)
TREE=$(git -C "$REPO" diff --quiet HEAD -- src test scripts CMakeLists.txt && echo clean || echo "uncommitted changes")
worst=0
for t in network_partition node_kill; do
    [ "$WHICH" = all ] || [ "$WHICH" = "$t" ] || continue
    out=$BUILD/chaos-runs/$t-$SEED-$(date -u +%Y%m%dT%H%M%S)
    mkdir -p "$out"
    if [ "$t" = node_kill ]; then
        "$BUILD/$t" "$SEED" "$DURATION" "$out" "$BUILD" > "$out/stdout.txt" 2>&1
    else
        "$BUILD/$t" "$SEED" "$DURATION" "$out" > "$out/stdout.txt" 2>&1
    fi
    rc=$?
    line=$(head -1 "$out/summary.txt" 2>/dev/null)
    field() { echo "$line" | tr ' ' '\n' | sed -n "s/^$1=//p"; }
    verdict=$(echo "$line" | sed -n 's/.*-> //p')
    [ -n "$verdict" ] || verdict="(no summary; see $out/stdout.txt)"
    # M5: with KV_SNAPSHOT_THRESHOLD set (inherited by in-process nodes and
    # server processes alike) the row says so, with the snapshot installs the
    # nodes logged.
    label=$t
    if [ -n "${KV_SNAPSHOT_THRESHOLD:-}" ]; then
        installs=$(cat "$out/stdout.txt" "$out"/logs/*.log 2>/dev/null | grep -c "installed snapshot")
        label="$t (KV_SNAPSHOT_THRESHOLD=$KV_SNAPSHOT_THRESHOLD KV_SNAPSHOT_KEEP=${KV_SNAPSHOT_KEEP:-default}, $installs installs)"
    fi
    printf '| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n' \
        "$(date -u '+%Y-%m-%d %H:%M')" "$COMMIT" "$TREE" "$label" "$SEED" "$DURATION" \
        "$(field faults)" "$(field ops)" "$(field ambiguous)" "$verdict" "$rc" >> "$DOC"
    echo "$t seed $SEED: $verdict (exit $rc) -> $out"
    [ "$rc" -gt "$worst" ] && worst=$rc
done
exit $worst
