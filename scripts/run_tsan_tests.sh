#!/bin/sh
# Runs every test listed in scripts/tsan_tests.txt from a TSan build dir.
# Usage: scripts/run_tsan_tests.sh <build-dir>
# Exit 0 only if every test exits 0 and TSan printed no report.
set -u
build_dir=${1:?usage: run_tsan_tests.sh <build-dir>}
list="$(dirname "$0")/tsan_tests.txt"
failed=0
for t in $(grep -v '^#' "$list" | grep -v '^$'); do
  log="$build_dir/tsan-$t.log"
  (cd "$build_dir" && TSAN_OPTIONS="halt_on_error=1 second_deadlock_stack=1" "./$t") >"$log" 2>&1
  rc=$?
  reports=$(grep -c 'WARNING: ThreadSanitizer' "$log")
  echo "$t: exit $rc, $reports TSan report(s)"
  if [ "$rc" -ne 0 ] || [ "$reports" -ne 0 ]; then
    failed=1
    tail -n 60 "$log"
  fi
done
exit $failed
