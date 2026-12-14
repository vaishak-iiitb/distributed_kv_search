# Phase 5 (M5): snapshots and log compaction

Before M5 the Raft log grew forever, and every restart applied all of it
again on top of the KV state already on disk (STATUS.md, limitation #1).
This milestone has two parts:

1. Local snapshots. A node checkpoints its own KV engine, drops the log
   before the checkpoint, and restarts from it.
2. InstallSnapshot. A leader sends a snapshot to a follower whose next
   entry it no longer holds.

Both are done. Snapshots are on by default:
`RaftNodeConfig::snapshot_threshold_entries = 10000` and
`snapshot_keep_entries = 1000`. Setting the threshold to 0 turns them off.
`KV_SNAPSHOT_THRESHOLD` and `KV_SNAPSHOT_KEEP` override both values in any
process (a test knob for the chaos runs).

## What a snapshot is

A snapshot is an LSM checkpoint, not a key dump. `KVEngine::Checkpoint(dir)`
does the following:

1. Flushes the memtable to an SSTable, under the engine mutex.
2. Lets the engine compact if that flush made it due. Without this,
   frequent snapshots pile up small SSTables, and every `Get` has to open
   them all.
3. Hard-links every live SSTable into `dir`.

SSTables are immutable, and a hard link keeps a file alive after the
engine's compaction deletes its own name for it. The copy therefore costs
one link per file, not a pass over the data.

`<kv_data_dir>/snapshots/snap-<index, 20 digits>/` holds those links and a
`MANIFEST` (`src/raft/snapshot.h`). The manifest records:

- `last_included_index` and `last_included_term`
- the apply-time dedup table (`client_id` → last applied sequence number)
- every SSTable's name and size, oldest first
- a CRC32 over the manifest itself

Making it durable, in order:

1. Each linked file is synced, then the snapshot directory.
2. The manifest is written to a temp file, synced, and renamed.
3. The snapshot directory, built as `snap-….tmp`, is renamed into place.
4. The `snapshots/` directory and its parent are synced.

A crash at any point leaves either the old snapshots only, or the new one
complete. `LoadLatest` takes the newest snapshot whose manifest decodes
with a good CRC and whose files all exist with the listed sizes. `Prune(2)`
keeps the newest two and deletes leftover `.tmp` directories.

## The log starts after a snapshot

- **In memory.** `Log` has a base: `base_index()` and `base_term()`. Entries
  at or below the base are gone. `at()` returns nothing for them,
  `term_at(base)` is `base_term`, and `last_index() = base + size()`.
  `compact_through(i)` moves the base forward; `reset(i, t)` replaces the
  whole log.
- **On disk.** A compacted log file begins with one header record: term
  2^64−1, which no real entry has, and the command `BASE <index> <term>`,
  with the usual checksum. A file without the header starts at index 1, so
  log files written before M5 read as before. `durable_index()` is the
  base plus the durable record count, and that is what the M3b commit rule
  counts the leader's own copy up to.
- **On a follower.** Entries at or below its base are committed, so by
  Leader Completeness they match the leader's. An AppendEntries whose
  `prev_log_index` is below the base passes the consistency check, and
  entries at or below the base are skipped.

## When a snapshot is taken

A node takes a snapshot as soon as `snapshot_threshold_entries` entries
have been applied since its last one. It does so where they are applied,
under the node lock, because the checkpoint must be a consistent cut at
`last_applied`. The plan was to check from the driving loop every 10 ms.
In `log_growth_test` a single node applied hundreds of entries between
checks, so its log ran to 311 entries against a threshold of 50.

`TakeSnapshot(keep)` makes the snapshot durable first. Only then does it
compact the log through `last_applied − snapshot_keep_entries` and
rewrite the log file. The kept tail lets a follower that is slightly behind
catch up from the log.

## Restart

If a snapshot exists, the KV engine is rebuilt from it, and the engine
directory's old contents are not trusted:

1. Its `wal_*.log` and `sst_*.sst` files are deleted.
2. The snapshot's SSTables are hard-linked in.
3. `last_applied`, `commit_index` and the dedup table come from the
   manifest.

The KV state is then exactly the snapshot plus the entries applied after it.
Without a snapshot, nothing changes: the engine directory is reused and the
whole log is applied again, as before.

Two crash states need care:

- **The log ends before the snapshot.** A leader applies entries that a
  majority of followers stored even if its own copy is not yet durable
  (M3b), so a crash can lose its log tail but keep a snapshot past it.
  Restart then resets the log to start after the snapshot and rewrites the
  file. Without that, new entries would get indexes the snapshot already
  covers.
- **The only readable snapshot ends before the log's base.** This
  happens if the newest snapshot is unreadable and an older one is all
  that is left. Entries between that snapshot and the log's base are in no
  file. The node aborts with a message instead of serving a state with a
  hole in it.

## InstallSnapshot

**Messages** (`rpc.h`, type bytes 5 and 6, appended so the older types
keep theirs). A snapshot travels as a numbered sequence of chunks of at most
`snapshot_chunk_bytes` (1 MiB): each SSTable in order, then the `MANIFEST`.

- `InstallSnapshotRequest` carries the snapshot's index and term, the
  chunk's `seq`, a file name, the data, and two flags: `file_done` and
  `done_all`.
- `InstallSnapshotResponse` carries the answered `seq`, the `next_seq` the
  follower wants, and `installed`.

The follower stores only the chunk numbered `next_seq` of what it has
staged, and `seq` 0 starts the staging over. So a lost, duplicated or
reordered chunk, a follower that restarted mid-transfer, and a leader that
changed all come down to "send chunk `next_seq`". The leader keeps one
chunk in flight per follower, and resends it after ten heartbeat intervals
without an answer.

**Who does what.**

- **Pure core** (`state_machine.cpp`):
  - A leader whose `next_index` for a peer is at or below its log's base
    reports the peer in `HandleResult::snapshot_needed` instead of sending
    AppendEntries. This covers proposals, acks and rejections.
  - The follower's term check is the same as for AppendEntries. A request
    from an old term is refused with the follower's term, and a candidate
    in the same term steps down.
  - `install_snapshot(state, index, term)` keeps the log after `index` if
    the entry there has `term`, and drops the whole log otherwise (Raft §7).
    It ignores a snapshot at or below `commit_index`.
  - An `installed` reply sets `match_index` to the snapshot's index, and
    the next batch of entries goes out at once.
- **`RaftNode`** runs the transfer. On each heartbeat round it also starts
  one for any peer whose next entry is compacted away. A rejection is not
  enough to catch every such peer. If a follower was down when its last
  request was lost, the leader still counts that request as in flight, and
  heartbeats to a peer that needs a snapshot go at index 0. Those always
  succeed and move nothing. Without the per-round check the follower never
  caught up (`snapshot_install_test` case 1: no chunk was ever sent). If
  the snapshot being sent is pruned (two newer ones exist), the transfer
  restarts with the newest one.
- **`PersistentRaftNode`** stages chunks in
  `<kv_data_dir>/snapshots/incoming`. Each file is synced when its last
  chunk arrives. On the `MANIFEST` chunk it runs the install:
  1. Decode the manifest and check every file's size.
  2. Rename the directory into place as `snap-<index>` and sync it. From
     here on, a restart rebuilds the state machine from it.
  3. Install into the core, then rewrite the log file.
  4. Swap in a KV engine built from the snapshot, and restore the dedup
     table.

  A follower that has already committed past the snapshot answers
  `installed` at once. That also covers an install whose reply was lost.

**Heartbeats.** A peer that needs a snapshot gets heartbeats with
`prev_log_index = 0`. They always pass its log check, reset its election
timer, and echo the ReadIndex round, and their replies (match 0) move
nothing. A snapshot chunk from the current leader also resets a follower's
election timer.

**Restart after an install.** If the log disagrees with the snapshot at
its last index (a crash after the snapshot was moved into place but before
the log was rewritten), the whole log goes, as `install_snapshot` would
have done.

**A failed log rewrite** after the base moved (compaction, install,
restore) stops the process (`RewriteLogOrDie`). The log file would no
longer match the in-memory log, and the next append would land at the
wrong index.

## Evidence: restart cost and write latency

[m5/restart.md](m5/restart.md) is generated by `scripts/bench_restart.sh`
(one node, 100-byte values, 3 restarts per size). "Before" is a04062b,
the last commit before M5.

- **Restart time.** Before M5 it grew with every write ever made: 327 ms
  after 10,000 writes, 1,044 ms after 100,000, and 28,160 ms after
  1,000,000 (median of 3), applying every entry each time. With snapshots
  it stays at 264–331 ms and applies at most the entries since the last
  snapshot (9,978 after 1,000,000 writes). About 150–300 ms of every
  restart is the election timeout before this single node makes itself
  leader, so the remaining cost is small.
- **Disk.** 280.9 MiB → 122.2 MiB after 1,000,000 writes: the log no longer
  keeps every entry next to the engine's copy of the data.
- **Write latency** over 1,000,000 writes from 8 clients, plain fsync:
  - p50 is the same with snapshots on and off (0.07 ms), and p99 too
    (2.25 vs 2.36 ms, overlapping ranges);
  - p99.9 is higher with snapshots on: 9.97 ms against 8.10 ms, with no
    overlap between the three runs of each. This is the pause under the
    node lock while the memtable flushes, the SSTables are linked and the
    kept log tail is rewritten;
  - the maximum is about 2.4 s both ways, so snapshots do not cause it. The
    cause was not investigated. The engine's full compaction under its
    mutex is a candidate.

The plan also asked for a chart. The table alone is here.

## Changes from the plan

- **No per-file CRCs in the manifest, only sizes.** A CRC would read all
  the data under the node lock, and the checkpoint is meant to cost
  O(number of files). The files are synced before the manifest is written,
  so a crash cannot leave them short. A CRC would catch only corruption at
  rest, and nothing else in the engine checks for that either.
- **Snapshots are taken at apply time, not from the driving loop** (see
  above).
- **InstallSnapshot carries no ReadIndex round.** Heartbeats to a peer
  that needs a snapshot still echo the round, so reads are confirmed as
  before.
- **The log is rewritten under the node lock.** It holds only the kept
  tail plus anything newer, so the rewrite is short. Its cost is part of
  the snapshot pause, which is still to be measured.

## Tests

- `log_test`: the base, `compact_through` bounds, truncation across the
  base, `reset`.
- `persistence_test`: a log file with a base round-trips, appends continue
  after it, a header-only file works, and a file without a header starts
  at 1.
- `snapshot_test`:
  - the manifest round-trips and rejects damage (a changed byte, a cut
    file, a file name with `/`);
  - `LoadLatest` skips a `.tmp` directory, a cut-short file and a
    directory without a manifest;
  - `Prune` behaves as described;
  - a failed fill leaves nothing behind;
  - an engine checkpoint is unaffected by later writes and compaction, and
    keeps tombstones;
  - a compacted follower accepts `prev_log_index` below its base, checks
    the term at its base, and never truncates below it.
- `log_growth_test` (fails before M5: the log held 5,001 entries, and a
  restart applied 5,002):
  1. One node, 5,000 writes, threshold 50, keep 20: the log file holds
     fewer than 200 entries (69 in the run below), a restart applies fewer
     than 200 (50), and every write reads back.
  2. The dedup table survives a restart from a snapshot. Client 77's
     sequence 1 is retried after sequence 2, with both behind a snapshot
     and out of the log, and the key keeps sequence 2's value.
  3. Three nodes, 2,000 writes: every log stays under 200 entries, and
     after all three restart every write reads back from the leader.
  4. A log file cut to end 4 entries before the snapshot: the restart
     starts the log after the snapshot, a new write lands, and both it and
     the old writes survive another restart.
  5. A snapshot next to an uncompacted full log: the restart applies only
     what follows the snapshot.

  6. `snapshots` is a plain file, so every snapshot fails: the log file
     keeps every entry (base 0), and a restart has every write.
- `rpc_test`: both new messages round-trip, keep type bytes 5 and 6, and
  every prefix of a chunk frame asks for more bytes.
- `snapshot_test`, pure core:
  - a leader reports `snapshot_needed` instead of sending AppendEntries
    when `next_index` is at or below its base, after a proposal or a
    rejection (and not at base + 1);
  - a stale-term chunk is refused, and a candidate steps down;
  - `install_snapshot` keeps a matching suffix, drops a conflicting or
    short log, and ignores an old snapshot;
  - an `installed` reply moves the leader on, and a later term deposes it;
  - 300 random 5-node `FakeCluster` runs mix reordering, loss, elections,
    random compaction and installs. All 300 converge, with 446 installs.
    In every run, a committed entry seen at an index never changes on any
    node.
- `snapshot_install_test` (3 nodes; threshold 50, keep 20, 4 KiB chunks):
  1. C is down for 2,000 writes. It installs a 63-chunk snapshot,
     converges, gets 300 later writes through the log, and, once elected
     leader, reads all 2,000 keys back correctly.
  2. The transfer to C stalls after k of 32 chunks (C drops the rest), for
     k = 1, 8, 16 and 31. C restarts, starts over from chunk 0 and
     converges.
  3. The leader stops 3 chunks into a transfer. The new leader sends its
     own snapshot and C converges.
  4. C drops every AppendEntries that carries entries, so no rejection
     reaches the leader. C still gets a snapshot. Without the leader's
     per-round check it got none (0 installs in 3 of 3 runs).

  The first version of this test failed 2 of 20 runs. When C was elected
  first, the test restarted it and assumed another node would win, and C
  sometimes won again. The test now stops C before waiting for a leader.

Chaos (`scripts/run_chaos.sh`, rows in `docs/chaos-results.md`). Seeds
11–15 ran for 120 s each, through both chaos tests, with
`KV_SNAPSHOT_THRESHOLD=50 KV_SNAPSHOT_KEEP=20`:

- `network_partition`: 15–25 snapshot installs per run;
- `node_kill`: 43–66 installs per run;
- all 10 runs linearizable, with no ambiguous operations.

Eight of the rows say "uncommitted changes": `bench/restart_bench.cpp`,
`scripts/bench_restart.sh` and a CMake target for them were added while
the suite ran. The chaos binaries' sources did not change; the only
edit to their build was that new, unrelated CMake target.

Mutations (`test/mutations/`, results in `docs/mutations.md`):

| patch | the bug | caught by |
|---|---|---|
| `snapshot-drops-dedup` | restart does not restore the dedup table | `log_growth_test` case 2 |
| `restore-keeps-short-log` | restart keeps a log that ends before the snapshot | `log_growth_test` case 4 |
| `snapshot-off-by-one` | the snapshot claims `last_applied + 1` | `log_growth_test` |
| `compact-before-manifest-durable` | the log is compacted before the snapshot exists | `log_growth_test` case 6 |
| `install-keeps-conflicting-suffix` | an install keeps the log after the snapshot without checking the term there | `snapshot_test` (`install_snapshot` unit case; the 300 random runs do not catch it) |
| `heartbeat-starts-no-transfer` | only a rejection starts a transfer | `snapshot_install_test` case 4 |

Each was killed in 3 of 3 runs, but two only on the second try:

- `heartbeat-starts-no-transfer` first survived 3 of 3. Once the test
  stopped C before waiting for a leader, a rejection always reached the
  leader, and case 1 no longer needed the per-round check. Case 4 was added
  for it: C drops every request that carries entries, so no rejection
  arrives.
- `restore-keeps-short-log` survived 3 of 3 at e7be6ed. Part 2's new
  restore check (the log disagrees with the snapshot at its last index)
  also resets a log that ends before the snapshot, so the original
  one-line mutant changed nothing. The patch now disables both resets. Five older patches stopped applying once
this milestone's changes moved code around (`partial-ack-resends`,
`propose-ignores-in-flight`, `restore-keeps-short-log`,
`rewrite-no-dir-sync`, `torn-tail-not-cut`). They were regenerated with the
same bug against the current code. `no-noop-no-barrier`, `putv-equal-wins`
and `putv-unconditional` were already stale before M5 and still are.
