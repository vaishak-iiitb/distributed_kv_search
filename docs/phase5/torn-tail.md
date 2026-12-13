# Bug I: records appended after a torn tail were lost on the next restart

Found in Phase 5 while rewriting `PersistedLogStore` for group commit (M3b).
It is in the code since Step 6, and it is a durability bug that can break
Raft's safety.

## What was wrong

The Raft log file is a sequence of records: checksum, term, length,
command. A crash in the middle of an append leaves a torn record at the
end: a partial header, or a body whose checksum does not match. On restart,
`PersistedLogStore::Replay` reads records until the first one that is
incomplete or fails its checksum, then stops. That part was right: an entry
that was never completely written was never acknowledged either.

The bug was what came next. The store opened the file for appending, and
new records went **after** the torn bytes. On the next restart `Replay`
stopped at the same torn record again, so every record written since the
first restart could not be read, although each one had been fsync'd.

Why this matters for Raft: a follower acknowledges an AppendEntries only
after the entries are on disk, and the leader counts that acknowledgement
toward a majority. Consider a follower that:

1. crashed once in the middle of an append;
2. restarted, accepted new entries, and acknowledged them;
3. restarted again.

That follower silently loses those acknowledged entries. If its ack was
part of the majority that committed an entry, the entry is now held by
fewer than a majority. A later leader can be elected without it and
overwrite it: a committed entry lost.

It takes two restarts and a torn first write, so it is rare. None of the
existing tests or chaos runs hit it. The chaos tests kill processes, and a
SIGKILL during `write()` can tear a record only if the process dies between
two partial writes of one record.

## Reproduction

Two tests, written before the fix:

- `test_log_store_appends_after_torn_tail_survive_restart`
  (`test/unit/raft/persistence_test.cpp`):
  1. Append 2 records.
  2. Add 5 bytes of a cut-off record.
  3. Restart and append 2 more.
  4. Restart and replay.

  Run against the code at the start of Phase 5 (a worktree of the previous
  commit, with only the new test copied in):

  ```
  persistence_test.cpp:297: CHECK failed: count == 4
  persistence_test.cpp:298: CHECK failed: replayed.size() == 4 && replayed[2] == "cmd3" && replayed[3] == "cmd4"
  ```

  Only the first 2 of the 4 records came back.

- `test_follower_entries_after_torn_write_survive_second_restart`
  (`test/unit/raft/persistent_node_test.cpp`): the same story through
  `PersistentRaftNode`, with the follower's acknowledgements checked. The
  mutation check below shows it fails without the fix.

## Fix

`Replay` now records the byte offset where the last good record ends
(`valid_bytes_`). The first time the file is opened for appending after a
replay, the store compares the file size with that offset. If the file is
longer, it cuts it back (`ftruncate`), fsyncs, and prints one line to stderr
saying how many bytes it dropped. New records then follow valid ones.

Cutting is safe: the bytes dropped belong to a record that never completed,
so it was never acknowledged. A record that completed passes its checksum,
so it is kept. A corrupt record in the middle of the file (a bit flip, say)
would also end the replay there and be cut. That loses the records after it
as well, but they were unreadable before this fix too, and the checksum
cannot tell which later records to trust.

`Rewrite` (the truncation path) writes a whole new file, so it resets the
offset.

## Mutation check

`test/mutations/torn-tail-not-cut.patch` disables the cut. Both tests catch
it in 3 of 3 runs (`scripts/mutation_check.sh`, rows in
[mutations.md](../mutations.md)): `persistence_test` and
`persistent_node_test`.
