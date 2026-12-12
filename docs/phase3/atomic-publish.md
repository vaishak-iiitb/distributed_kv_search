# Atomic shard-map publish (flag #3, Step 5)

## The bug

`MetadataClient::Publish` was a read followed by a write:

1. `Fetch()` the stored map and check that the new version is greater.
2. `Put("shardmap", new_map)`, unconditionally.

Nothing held the key between the two steps. Two publishers could both pass
step 1, and then both writes went through. Two outcomes are wrong:

* **Two winners.** Two operators publish *different* v5 maps. Both are told
  "published"; the last write silently replaces the first.
* **Version regression.** A slow publisher of v5 checks before a fast
  publisher of v6 writes, then writes after it. The stored map goes back to
  v5, and shard nodes that already run v6 never see a newer map again
  (they ignore versions that are not newer, by design).

`kv_admin` tried to detect the first case with a read-back after the write
(exit 5). That only noticed the loss after the newer map had already been
overwritten.

## The fix: a version max-register in the state machine

A new Raft command, `kPutIfNewer` (wire verb
`PUTV <client_id> <seq> <key> <version> <value>`), stores the value only if
`version` is strictly greater than the version stored with the key. The
check runs at **apply time**, inside the replicated state machine, so every
replica decides it the same way, in log order, with no window between the
check and the write.

`Publish` is now:

1. `Fetch()`: an early, cheap "already stale" answer. Not what makes it safe.
2. `PutIfNewer("shardmap", version, map)` and wait for commit. Committed only
   means the entry is in the log; it may have had no effect.
3. `Fetch()` again. This read is linearizable (ReadIndex, read-consistency.md
   section B), so it reflects our entry. If the stored bytes are ours:
   `kOk`. If a map of the same or a higher version is stored: `kStaleVersion`
   with that version. If the read fails: `kUnavailable`, and the outcome is
   unknown; `kv_admin` says to run `show`.

The version lives in the KV engine under `key + " @version"`. ClientServer
splits keys on whitespace, so no client key can name it.

## Why not compare-and-swap

The obvious design is CAS: "set the value to X if it is currently Y". It is
wrong *in this codebase* because of how a node restarts. `last_applied` is
not persisted, so on restart a node applies its **whole log again** on top
of the KV state already on disk (apply_test,
`test_applied_data_survives_restart_independently_of_raft_state`). For
plain PUT and DELETE that is harmless: re-applying a log gives the same
final state. For CAS it is not. `scripts/replay_model.py` searches all
logs of up to 4 operations over two values and finds:

```
CAS replay counterexample: ((('cas', 'A', 'B'), ('cas', None, 'A')), 'A', 'B')
max-register replay counterexample: None
```

That is: starting empty, `CAS(A -> B)` fails and `CAS(absent -> A)` succeeds,
so the final state is A. Replayed on top of A, `CAS(A -> B)` now succeeds
and the second fails, so the node comes back with B. The replicas then
disagree.

A max-register does not have this problem. Its final state is "the value
with the highest version in the log", whatever state the replay starts from,
as long as that state came from a prefix of the same log. The model checks
this exhaustively for the same small sizes; apply_test checks it on a real
`PersistentRaftNode` across a restart
(`test_put_if_newer_survives_full_log_replay`).

The apply writes the value first and the version second. If the node
crashes between the two, the disk has the new value with the old version,
and the replay applies the entry again. The other order could leave the new
version next to the old value, and the replay would skip the entry.

## Limits

* **Do not mix PUT/DELETE and PUTV on one key.** A plain PUT changes the
  value but not the stored version, and a DELETE leaves the version behind.
  The metadata group only ever writes `shardmap` through `Publish`.
* **Migration.** A map stored by an older build has no version key, so the
  first PUTV after upgrading applies regardless of version. Step 1 of
  `Publish` still refuses an older version in the normal, non-racing case.
* Identical bytes published twice are both `kOk`. That is correct: the same
  map is in force either way.
* `kv_admin publish` also refuses (exit 5) a map that moves keys between
  shards or changes a shard's node list, because the shard nodes would
  refuse it anyway (live-map-refresh.md). That check reads the stored map
  first, so it is advisory. The nodes' own check is what keeps data safe.

## Tests

* `metadata_group_test`, `test_concurrent_publishers_have_exactly_one_winner`,
  runs on a real 3-node group. Each of 5 rounds has two parts:
  * (a) 8 threads publish different maps with the same version. Exactly one
    may get `kOk`. The rest must get `kStaleVersion` naming that version,
    and the stored bytes must be the winner's.
  * (b) 8 threads publish 8 consecutive versions at once. The highest must
    end up stored.

  Before the fix (old `Publish`, built in a worktree at `d982b82` with only
  this test file added; generated row 12:24 in run-records.md): **0 / 3
  runs passed**. In every one of the 15 rounds, 2 to 8 publishers of the
  same version were told "published". In 12 of 15 rounds a lower version
  overwrote the highest one, for example "v4102 stored after racing
  v4100..v4107".
* `apply_test`: `test_put_if_newer_keeps_highest_version` (lower and equal
  versions have no effect) and `test_put_if_newer_survives_full_log_replay`
  (restart, the whole log is applied again, and the result is unchanged).
* `command_test`: PUTV round-trips its version. PUT and DELETE encode
  exactly as before. A truncated version is rejected.
* `test_map_update`: `test_unsafe_map_change_matches_what_nodes_refuse`.
  The map `kv_admin` refuses is exactly the map at least one node refuses.
* Manual `kv_admin` run against three real `kv_metadata_server`s
  (not script-recorded): v1 published (exit 0), v2 published (0), v1
  again (3, "holds map v2"), vnodes 128 -> 64 (5), one address of shard 1
  changed (5).
* After the fix, `metadata_group_test` passed 20 / 20 (generated row in
  run-records.md). Mutation checks are in mutations.md: every mutation of
  the fix is caught by at least one test.
