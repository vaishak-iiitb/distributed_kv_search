# Durability (Phase 5, M4)

STATUS limitation #3 listed three gaps:

- On macOS, Raft state was synced with plain `fsync`, not `F_FULLFSYNC`.
- A renamed file was never made durable by syncing its directory.
- The storage engine's WAL was never fsync'd.

M4 closes all three. It also adds a power-loss test that runs on real
files.

## What changed

**One sync helper** (`src/storage/file_sync.{h,cpp}`). Every durable
write in the project now goes through it.

- `SyncFd(fd)`:
  - On macOS it uses `fcntl(F_FULLFSYNC)`. Plain `fsync` on macOS hands
    the data to the drive but does not ask the drive to empty its own
    write cache, so a power loss can still lose it. `F_FULLFSYNC` does
    ask.
  - It falls back to `fsync` where the file system does not support
    `F_FULLFSYNC`.
  - On other systems it is `fsync`.
  - `KV_FSYNC_MODE=plain` forces plain `fsync` on macOS. This is a
    benchmark knob only, and it is announced on stderr.
- `SyncDir(dir)` syncs a directory the same way. It makes the creation,
  rename or removal of a file in that directory durable.
- Process-wide counts of full syncs, plain syncs and directory syncs, for
  tests.

**Raft persistence** (`src/raft/persistence.cpp`):

- Every fsync now goes through `SyncFd`:
  - the term/vote file
  - log appends and the group fsync (M3b)
  - the cut of a torn tail (Bug I)
  - `Rewrite`
- The directory is synced:
  - after the term/vote file is renamed into place
  - after `Rewrite` renames the new log into place. Only after that does
    the store count the new log as durable; if the directory sync fails
    it never claims more than the new file holds.
  - when the log file is first created. A record in a file whose
    directory entry was lost is lost too.
- `KV_UNSAFE_NO_FSYNC` skips these directory syncs, as it skips every
  other sync.

**Storage engine** (`KVEngine`, `Wal`, `SSTable`, `Compactor`): a new
constructor argument `WalSync`. Its default is the old behaviour, so
existing callers are unchanged.

- `kEveryWrite`:
  - Every WAL append is synced before `Put` or `Delete` returns. A new WAL
    file's directory is synced when the file is created.
  - A memtable flush syncs the new SSTable and its directory before the
    WAL is deleted.
  - Compaction syncs its output and directory before the input tables are
    deleted.
  - Before M4 the WAL was deleted after a flush while the SSTable that
    replaced it might still be only in the page cache. A power loss right
    after a flush could therefore lose data even with a synced WAL.
- `kNone` (the default): no syncs, as before.
- The standalone `kv_server` uses `kEveryWrite`: its WAL is the only copy
  of a write.
- Every engine under Raft uses `kNone`, and this is deliberate. The Raft
  log is synced before an entry is acknowledged, and on restart the whole
  log is applied again (there are no snapshots yet). So the engine's files
  are a cache of the log, and syncing them would only add cost. M5
  (snapshots) has to revisit this: once the log is truncated after a
  snapshot, the snapshot must be synced before the log prefix it replaces
  is dropped.

## Tests

### Unit tests: is each sync performed?

- `test_durability` (new):
  - `SyncFile` and `SyncDir` succeed. On macOS both use `F_FULLFSYNC`, and
    the plain-fsync fallback is not used (checked through the counts).
  - With `kEveryWrite`, a WAL does one sync per append, plus a directory
    sync when the file is created. With `kNone` it does none.
  - An engine with `kEveryWrite` syncs the WAL on every put. A flush syncs
    the SSTable and its directory, and the next WAL's directory entry. In
    one run: 16 puts and 1 flush gave 19 syncs, 2 of them directories. The
    data reads back after a restart. With `kNone` the engine does no syncs.
- `persistence_test`, `test_directory_synced_after_create_and_rename`:
  - each of these syncs the directory exactly once: a term/vote save,
    creating the log file, and `Rewrite`
  - an append to an existing log file syncs no directory

These show that each sync is performed, not that the data then survives a
power loss. The LazyFS test is for that.

### Power loss on LazyFS

[LazyFS](https://github.com/dsrhaslab/lazyfs) (commit `3edad01`) is a FUSE
file system. It keeps written data in its own cache until it is synced,
and on `lazyfs::clear-cache` it drops everything not synced, which is a
simulated power loss. `docker/lazyfs.Dockerfile` builds it in a privileged
Linux container. This ran on Docker Desktop on this Mac.

`test/crash/power_loss.sh <trials> [mode]`. Each trial:

1. Start the servers, with every data directory on the LazyFS mount.
2. Two clients write as fast as they can. Each records every write
   answered `OK`, on the container's own disk, synced.
3. After 3 s, SIGKILL every server while writes are in flight, then
   `lazyfs::clear-cache`. This is a power loss of all nodes at the same
   moment.
4. Restart the servers and read back every acknowledged write; for the
   Raft group, through the leader. The trial passes only if none is
   missing. A server that cannot start from what survived counts as a
   failed trial.

Modes:

- `safe`: a 3-node Raft group (`kv_metadata_server`).
- `unsafe`: the same group with `KV_UNSAFE_NO_FSYNC=1`. It must lose
  writes; this shows the test can see a loss at all.
- `single`: the standalone `kv_server`.

Results (the per-trial lines of the two 50-trial runs are in
[m4/power_loss_safe.txt](m4/power_loss_safe.txt) and
[m4/power_loss_single.txt](m4/power_loss_single.txt), as the script printed them):

| Mode | Code | Trials that lost no acknowledged write | Acknowledged writes per trial |
| --- | --- | --- | --- |
| safe (Raft) | M4 | 50 of 50 | 482-5,240 |
| single (kv_server) | M4 | 50 of 50 | 6,855-8,062 |
| unsafe (Raft, no fsync) | M4 | 0 of 3 (every acknowledged write lost) | 5,343-5,733 |
| single (kv_server) | 30ad96f, before M4 | 0 of 3 (every acknowledged write lost) | 7,536 and 8,079 in trials 2 and 3 |
| safe (Raft) | 30ad96f, before M4 | 10 of 10 | 4,368-5,166 |

What the results show:

- **The standalone server lost every acknowledged write before M4 and
  none after.** Its WAL was flushed to the OS but never synced, so a power
  loss took everything since the last flush. This is the fix the test
  shows directly.
- **The Raft group survived power loss before M4 as well**, in 10 of 10
  trials. On Linux, before and after M4 differ only in the directory
  syncs; `F_FULLFSYNC` exists only on macOS. So the test confirms the
  Raft fsync path end to end, but it cannot tell the directory syncs
  apart.
- **LazyFS does not appear to model directory entries.** It drops unsynced
  file data, but as far as these runs show, it does not drop a file's
  creation or rename that was not followed by a directory sync. The
  pre-M4 Raft code, which never synced a directory, lost nothing. The
  directory syncs are therefore checked only by the unit tests above
  (they happen, in the right places), not shown to matter by a crash
  test. The M7 simulated disk is where to model this.
- **`F_FULLFSYNC` cannot be tested this way.** Containers run Linux, and
  a drive's cache flush is not something a file system can fake. Its
  evidence is the unit test (the call is made and succeeds on APFS) and
  the cost measured below.

## What F_FULLFSYNC costs

`scripts/fullfsync_cost.sh 3 10` runs raft3 at r0 and r50, with 8 and 32
client threads. Each cell runs twice: with the default sync (`F_FULLFSYNC`)
and with `KV_FSYNC_MODE=plain` (plain `fsync`, as before M4). 3 runs per
cell, interleaved, Release build, at the M4 tree. The table is generated:
[m4/fullfsync-results.md](m4/fullfsync-results.md). Medians:

| cell | ops/s, F_FULLFSYNC | ops/s, plain fsync | plain / full | p50 ms, full vs plain |
| --- | --- | --- | --- | --- |
| raft3 r0 t8 | 309 | 17,444 | 56× | 24.9 vs 0.41 |
| raft3 r0 t32 | 520 | 19,149 | 37× | 57.8 vs 1.50 |
| raft3 r50 t8 | 338 | 15,222 | 45× | 23.1 vs 0.48 |
| raft3 r50 t32 | 592 | 18,228 | 31× | 50.6 vs 1.60 |

**On this laptop, F_FULLFSYNC makes replicated writes 31 to 56 times
slower.** Why:

- An `F_FULLFSYNC` has to wait for the drive to empty its cache; a
  plain `fsync` stops once the drive has the data. (Not timed separately
  here: the p50 latencies above are the whole write, client to commit.)
- All three replicas share one SSD, and each `F_FULLFSYNC` flushes the
  whole drive's cache. So the three nodes' flushes queue behind each
  other. On three machines each node would have its own drive.

Group commit (M3b) and batching (M3c) do help. With 32 client threads the
group commits 1.7× (r0) and 1.8× (r50) more writes than with 8. fsyncs per
write, all replicas together, fall from 1.03 to 0.57 at r0, and entries
per AppendEntries rise from 4.5 to 15.5. But that is far from closing a
gap of 30 to 56 times.

**The decision.**

- `F_FULLFSYNC` stays the default. It is the only sync on macOS that makes
  "acknowledged" mean "survives a power loss". Go's `File.Sync` on darwin
  uses it too. SQLite offers it as `PRAGMA fullfsync`, off by default, so
  not every system makes this choice.
- `KV_FSYNC_MODE=plain` gives the old speed, with the old risk: a power
  loss can lose writes still in the drive's cache. It is a benchmark knob,
  announced on stderr.
- On Linux nothing changes: `fsync` already asks the drive to flush its
  cache.

**Earlier numbers.** Every benchmark before M4 used plain `fsync`. That
includes Phase 4's `benchmarks.md`, the M2 cells and the M3 rerun. They
measure what the code did then, not what the M4 default does on macOS.
To compare a run made after M4 with them, use `KV_FSYNC_MODE=plain`.

The test suite takes longer now: `ctest` 159 s instead of about 90 s on
this machine.

## Mutations

[mutations.md](../mutations.md) has the rows.

- `wal-every-write-no-sync`: with `kEveryWrite`, the WAL skips its sync.
  - `test_durability` kills it in 3 of 3 runs.
  - `power_loss.sh 3 single` on the mutated tree kills it too: 3 of 3
    trials lost every acknowledged write (5,592–6,549 per trial). That run
    is not in mutations.md; `mutation_check.sh` drives a cmake target,
    not the container.
- `rewrite-no-dir-sync`: `Rewrite` skips the directory sync after its
  rename. `persistence_test` kills it in 3 of 3 runs (through the
  directory-sync count). No crash test can kill it, because LazyFS does
  not drop directory entries (above).
