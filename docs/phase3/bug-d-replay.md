# Bug D replay on the M1 Mac: fail -> fix -> pass

The Bug D fix (`match_index` inflation, see [read-consistency.md](read-consistency.md),
section D) was written and first verified in a Linux sandbox and committed as
`f72d767`. This replay repeats the whole sequence on the owner's Mac, so the
evidence for "the tests fail without the fix and pass with it" comes from this
machine.

## Method

1. A git worktree at `ea34619`, the commit just before the fix.
2. **Stage `prefix-old-test`:** build and run the reproduction test exactly as
   it existed before the fix (the 74-line `stale_ack_commit_test`, built but
   not registered with ctest because it was known to fail).
3. Copy the tests from `f72d767` into the worktree (new `stale_ack_commit_test`,
   new `ack_match_index_test`, updated `rpc_test` and `commit_test`) and the
   CMakeLists that registers them. **No source change yet.** These tests do not
   even compile, because `AppendEntriesResponse` has no `match_index`.
4. Apply the fix in three pieces, rebuilding and running all four tests after
   each piece:
   - **`wire`:** the `match_index` field in `rpc.h`, its encode/decode in
     `rpc.cpp`, and `operator==`.
   - **`follower`:** `on_append_entries` fills `match_index =
     prev_log_index + entries.size()` on success.
   - **`leader`:** `on_append_entries_response` uses the reported value:
     `match = max(match, min(resp.match_index, last_index))`,
     `next = max(next, match + 1)`.
5. Compare the worktree's `src/` with `f72d767`: they must be identical.

Every run is recorded below by `scripts/record_run.sh`. The `STAGE=` in the
command column names the stage, and `git commit` is the worktree's base commit
(`ea34619`). From stage 3 on, the tree shows "uncommitted changes" because the
fix is being applied by hand.

## What each stage is expected to show, and why

| Stage | `stale_ack_commit_test` | `ack_match_index_test` | `rpc_test` | `commit_test` |
| --- | --- | --- | --- | --- |
| `wire` | FAIL: the leader still ignores the field and sets `match = next` | FAIL | PASS: the field round-trips; the old 14-byte frame is rejected | PASS |
| `follower` | FAIL: followers report correctly, but the leader still guesses | FAIL: the follower checks pass, but the leader and property checks fail | PASS | PASS |
| `leader` | PASS | PASS | PASS | PASS |

The `follower` stage matters for interviews. Making the follower honest is not
enough by itself, because the inflation happens in the leader's bookkeeping.
The fix needs both halves.

## Results

Rows below are appended by scripts/record_run.sh from real exit codes.

| date (UTC) | git commit | tree | command | runs | passed | failed | exit codes | seconds | machine |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2026-12-12 10:36 | ea34619 | clean | `env STAGE=prefix-old-test ./stale_ack_commit_test` | 1 | 0 | 1 | 1x1 | 0 | Darwin arm64 |
| 2026-12-12 10:36 | ea34619 | uncommitted changes | `env STAGE=tests-only cmake --build build --target stale_ack_commit_test ack_match_index_test` | 1 | 0 | 1 | 2x1 | 0 | Darwin arm64 |
| 2026-12-12 10:36 | ea34619 | uncommitted changes | `env STAGE=wire ./stale_ack_commit_test` | 1 | 0 | 1 | 1x1 | 0 | Darwin arm64 |
| 2026-12-12 10:36 | ea34619 | uncommitted changes | `env STAGE=wire ./ack_match_index_test` | 1 | 0 | 1 | 1x1 | 1 | Darwin arm64 |
| 2026-12-12 10:36 | ea34619 | uncommitted changes | `env STAGE=wire ./rpc_test` | 1 | 1 | 0 | 0x1 | 1 | Darwin arm64 |
| 2026-12-12 10:36 | ea34619 | uncommitted changes | `env STAGE=wire ./commit_test` | 1 | 1 | 0 | 0x1 | 0 | Darwin arm64 |
| 2026-12-12 10:36 | ea34619 | uncommitted changes | `env STAGE=follower ./stale_ack_commit_test` | 1 | 0 | 1 | 1x1 | 1 | Darwin arm64 |
| 2026-12-12 10:36 | ea34619 | uncommitted changes | `env STAGE=follower ./ack_match_index_test` | 1 | 0 | 1 | 1x1 | 0 | Darwin arm64 |
| 2026-12-12 10:36 | ea34619 | uncommitted changes | `env STAGE=follower ./rpc_test` | 1 | 1 | 0 | 0x1 | 1 | Darwin arm64 |
| 2026-12-12 10:36 | ea34619 | uncommitted changes | `env STAGE=follower ./commit_test` | 1 | 1 | 0 | 0x1 | 0 | Darwin arm64 |
| 2026-12-12 10:37 | ea34619 | uncommitted changes | `env STAGE=leader ./stale_ack_commit_test` | 1 | 1 | 0 | 0x1 | 1 | Darwin arm64 |
| 2026-12-12 10:37 | ea34619 | uncommitted changes | `env STAGE=leader ./ack_match_index_test` | 1 | 1 | 0 | 0x1 | 1 | Darwin arm64 |
| 2026-12-12 10:37 | ea34619 | uncommitted changes | `env STAGE=leader ./rpc_test` | 1 | 1 | 0 | 0x1 | 0 | Darwin arm64 |
| 2026-12-12 10:37 | ea34619 | uncommitted changes | `env STAGE=leader ./commit_test` | 1 | 1 | 0 | 0x1 | 1 | Darwin arm64 |

## Conclusion

- Every stage came out as predicted in the table above. That includes the
  `follower` stage: an honest follower is not enough while the leader keeps
  guessing.
- `tests-only` exits 2 because the build fails: `stale_ack_commit_test.cpp:38:
  no member named 'match_index' in 'raft::AppendEntriesResponse'`.
- `prefix-old-test` (the real pre-fix code and test) fails exactly 2 checks:
  `match_index[1] <= log.last_index()` (the leader believes a follower holds
  an entry beyond the leader's own log), and `commit_index < proposed.index`
  (the leader committed an entry that only it holds).
- At the `follower` stage the property test reports, for example,
  `nodes=3 seed=3: match_index[1]=44 exceeds leader last_index=30`.
- After the `leader` stage, `git diff f72d767 -- src` in the worktree is empty,
  and `ack_match_index_test.cpp` is byte-identical to the one in `f72d767`. So
  the committed fix is exactly the code derived here. Full `ctest` in the
  worktree: 34 / 34.

Sanitizers on the fixed code (`main`, macOS) are recorded in
[../run-records.md](../run-records.md). The whole ctest suite passes under
ASan+UBSan, with UBSan set to abort on its first report. `multi_shard_test`
under ASan+UBSan left no report from any of its 9 server processes. Reports
were sent to a `log_path` directory, and that directory was first shown to
capture a deliberate signed overflow. LeakSanitizer is not available on macOS
arm64, so leaks are not checked.

The worktree run used `cmake --build`; the fix was applied by hand with the
same edits as `f72d767`.
