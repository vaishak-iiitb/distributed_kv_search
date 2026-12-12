#!/bin/sh
# Mutation check: proves a test can detect a specific bug.
#
#   scripts/mutation_check.sh <patch> <runs> <cmake-target> [args for the test...]
#
# 1. Makes a throwaway git worktree at HEAD (your checkout is never touched).
# 2. Applies <patch>, a deliberate bug (test/mutations/*.patch). If the patch
#    no longer applies, that is reported (exit 2): the mutation has gone stale
#    and must be rewritten against the current code.
# 3. Builds <cmake-target> and runs it <runs> times through record_run.sh,
#    appending one row to docs/mutations.md. The command column shows
#    MUTATION=<patch name>.
#
# Reading a row: "failed" counts the runs in which the test CAUGHT the bug.
# The mutation is "killed" if at least one run failed. "passed" counts runs
# where the bug slipped through. A test that kills a mutation in only some
# runs detects the bug only probabilistically, and the doc should say so.
#
# Exit: 0 = killed (test detects the bug), 1 = survived, 2 = setup problem.

set -u

[ "$#" -ge 3 ] || { echo "usage: $0 <patch> <runs> <cmake-target> [test args...]" >&2; exit 2; }
patch="$1"; runs="$2"; target="$3"; shift 3

repo="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
case "$patch" in /*) ;; *) patch="$PWD/$patch" ;; esac
[ -f "$patch" ] || { echo "no such patch: $patch" >&2; exit 2; }
name="$(basename "$patch" .patch)"

wt="$(mktemp -d "${TMPDIR:-/tmp}/mutation-$name.XXXXXX")"
cleanup() { git -C "$repo" worktree remove --force "$wt" >/dev/null 2>&1; rm -rf "$wt"; }
trap cleanup EXIT INT TERM

git -C "$repo" worktree add --detach -q "$wt" HEAD || exit 2
if ! git -C "$wt" apply "$patch"; then
    echo "mutation $name no longer applies to HEAD; rewrite it" >&2
    exit 2
fi
echo "mutation $name applied in $wt"

cmake -S "$wt" -B "$wt/build" -DCMAKE_BUILD_TYPE=RelWithDebInfo > "$wt/cmake.log" 2>&1 &&
    cmake --build "$wt/build" -j8 --target "$target" > "$wt/build.log" 2>&1
if [ $? -ne 0 ]; then
    echo "build of $target failed with mutation $name:" >&2
    tail -20 "$wt/build.log" >&2
    exit 2
fi

cd "$wt/build" || exit 2
RECORD_LOG_DIR="$repo/build/mutation-logs" \
    "$repo/scripts/record_run.sh" "$repo/docs/mutations.md" "$runs" -- \
    env MUTATION="$name" "./$target" "$@"
if [ $? -eq 0 ]; then
    echo "SURVIVED: $target passed all $runs runs with mutation $name"
    exit 1
fi
echo "KILLED: $target caught mutation $name"
exit 0
