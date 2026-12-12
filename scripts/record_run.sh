#!/bin/sh
# Runs a command N times and appends ONE row to a Markdown table in a doc,
# computed from the real exit codes. Nothing in the row is typed by hand.
#
#   scripts/record_run.sh <doc.md> <runs> -- <command> [args...]
#
# Examples (from the repo root):
#   scripts/record_run.sh docs/runs.md 1  -- ctest --test-dir build
#   scripts/record_run.sh docs/runs.md 20 -- build/multi_shard_test build
#
# A run passes if and only if the command exits 0. The command runs in the
# current directory. Each run's output goes to $RECORD_LOG_DIR (default
# build/run-logs/) so a failure can be inspected; logs are not committed.
#
# If <doc.md> does not contain the table header yet, the header is appended
# first, so the same doc can hold other text above the table.
#
# Exit status: 0 if every run passed, 1 if any failed, 2 on bad usage.

set -u

usage() {
    echo "usage: $0 <doc.md> <runs> -- <command> [args...]" >&2
    exit 2
}

[ "$#" -ge 4 ] || usage
doc="$1"
runs="$2"
[ "$3" = "--" ] || usage
shift 3

case "$runs" in
    ''|*[!0-9]*) echo "runs must be a positive integer, got: $runs" >&2; exit 2 ;;
esac
[ "$runs" -ge 1 ] || { echo "runs must be at least 1" >&2; exit 2; }

# The commit recorded is that of the repo (or worktree) the command runs in.
# If it runs outside any repo (e.g. a build dir in /tmp), fall back to the
# repo this script lives in, so the row never says "unknown".
root="$(git rev-parse --show-toplevel 2>/dev/null ||
        git -C "$(dirname "$0")" rev-parse --show-toplevel 2>/dev/null || pwd)"
logdir="${RECORD_LOG_DIR:-$root/build/run-logs}"
mkdir -p "$logdir" || exit 2

# A name for this batch's log files, e.g. multi_shard_test-20261212T101500.
cmdname="$(basename "$1")"
stamp="$(date -u +%Y%m%dT%H%M%S)-$$"   # pid: two batches in one second must not share logs

pass=0
fail=0
codes=""   # space-separated exit code of every run, in order
start_all="$(date +%s)"
i=1
while [ "$i" -le "$runs" ]; do
    log="$logdir/$cmdname-$stamp-run$i.log"
    "$@" > "$log" 2>&1
    code=$?
    codes="$codes $code"
    if [ "$code" -eq 0 ]; then
        pass=$((pass + 1))
        echo "run $i/$runs: pass"
    else
        fail=$((fail + 1))
        echo "run $i/$runs: FAIL (exit $code, log: $log)"
    fi
    i=$((i + 1))
done
elapsed=$(( $(date +%s) - start_all ))

# "0x19 1x1": each distinct exit code with how many runs produced it.
code_summary="$(echo $codes | tr ' ' '\n' | sort -n | uniq -c | awk '{printf "%s%sx%s", sep, $2, $1; sep=" "}')"

commit="$(git -C "$root" rev-parse --short HEAD 2>/dev/null || echo unknown)"
if [ -n "$(git -C "$root" status --porcelain --untracked-files=no 2>/dev/null)" ]; then
    tree="uncommitted changes"
else
    tree="clean"
fi
machine="$(uname -sm)"
when="$(date -u '+%Y-%m-%d %H:%M')"
# Pipes would break the Markdown table.
cmdtext="$(printf '%s ' "$@" | sed 's/ $//; s/|/\\|/g')"

header='| date (UTC) | git commit | tree | command | runs | passed | failed | exit codes | seconds | machine |'
if [ ! -f "$doc" ] || ! grep -qF "$header" "$doc"; then
    {
        [ -s "$doc" ] && echo
        echo "Rows below are appended by scripts/record_run.sh from real exit codes."
        echo
        echo "$header"
        echo '| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |'
    } >> "$doc"
fi
echo "| $when | $commit | $tree | \`$cmdtext\` | $runs | $pass | $fail | $code_summary | $elapsed | $machine |" >> "$doc"

echo "recorded: $pass/$runs passed -> $doc"
[ "$fail" -eq 0 ]
