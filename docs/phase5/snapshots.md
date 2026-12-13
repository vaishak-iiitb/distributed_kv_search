# Phase 5 (M5): snapshots and log compaction

Before M5 the Raft log grew forever, and every restart applied all of it
again on top of the KV state already on disk (STATUS.md, limitation #1).
This milestone has two parts:

1. Local snapshots. A node checkpoints its own KV engine, drops the log
   before the checkpoint, and restarts from it. Done; this section.
2. InstallSnapshot. A leader sends a snapshot to a follower whose next
   entry it no longer holds. Not done yet.

Until part 2 lands, snapshots are off by default
(`RaftNodeConfig::snapshot_threshold_entries = 0`). Once a leader compacts
its log, a follower that needs an entry from before the leader's base
cannot catch up from the log, and only InstallSnapshot can bring it back.
Nothing outside the tests turns snapshots on yet.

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

## Changes from the plan

- **No per-file CRCs in the manifest, only sizes.** A CRC would read all
  the data under the node lock, and the checkpoint is meant to cost
  O(number of files). The files are synced before the manifest is written,
  so a crash cannot leave them short. A CRC would catch only corruption at
  rest, and nothing else in the engine checks for that either.
- **Snapshots are taken at apply time, not from the driving loop** (see
  above).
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

Mutations (`test/mutations/`, results in `docs/mutations.md`):

| patch | the bug | caught by |
|---|---|---|
| `snapshot-drops-dedup` | restart does not restore the dedup table | `log_growth_test` case 2 |
| `restore-keeps-short-log` | restart keeps a log that ends before the snapshot | `log_growth_test` case 4 |
| `snapshot-off-by-one` | the snapshot claims `last_applied + 1` | `log_growth_test` |

Each was killed in 3 of 3 runs.
