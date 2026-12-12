# Bug F: the WAL's fflush(nullptr) deadlocks the process

## Symptom

While I was writing the Step 5 race test, `metadata_group_test` (three Raft nodes
in one process) hung for more than 10 minutes in `Group::~Group()`. A stack
sample showed:

* one thread in `RaftTransport::HandleInboundConnection -> RaftNode::OnMessage
  -> PersistentRaftNode::ApplyCommitted -> KVEngine::Put -> Wal::Append ->
  fflush(nullptr) -> _fwalk -> flockfile`, waiting forever for a FILE lock,
  while holding its node's mutex;
* that node's driving loop and client threads waiting for the node mutex;
* the main thread joining that driving loop in `RaftNode::Stop()`.

No live thread was inside stdio holding the FILE lock it waited for.

## Cause

`Wal::Append` ended with `std::fflush(nullptr)`, commented as "the actual
durability point". It was not one:

* The WAL writes through an `std::fstream`. `fflush(nullptr)` flushes C
  stdio `FILE`s only, so it flushed nothing of the WAL's. `file_.flush()`,
  one line earlier, is what hands the record to the OS.
* Neither call fsyncs. See STATUS, "Observations not acted on".

What `fflush(nullptr)` did do was walk and lock every `FILE` in the process.
On this macOS libc, that deadlocks against other threads opening, writing
and closing `FILE`s at the same time. Raft persistence does exactly that
(`src/raft/persistence.cpp`: fopen, fwrite, fflush, fsync, fclose) for every
other node in the same process. `test/repro/fflush_all_deadlock.cpp`, a 40-line program with no project code
(three threads calling `fflush(nullptr)`, six threads doing
fopen/fwrite/fclose) hangs the same way within seconds.

## Fix

Delete the call. Behaviour is otherwise unchanged, because it flushed nothing
of the WAL. The WAL's comments now state what it does guarantee: the record
survives a process crash, not a power loss.

## Test

`test/unit/storage/test_wal_stdio.cpp` (in ctest) runs three WALs appending
alongside six stdio file-churn threads for 4 s. A watchdog thread calls
`_exit(1)` if all progress stops for 3 s, or if the workers do not finish
within 3 s of being told to stop. It reports with `write(2)`, because a
process deadlocked on stdio cannot printf.

Generated rows in run-records.md (both from commit `8c5753c` plus the
working tree; the order matters):

* 12:22: the original `wal.cpp` put back temporarily: **0 / 5 passed**
  (every run exits 1: "workers did not finish within 3 s of stop").
* 12:21: with the fix: **20 / 20 passed**.

Who hits it: any process that runs more than one Raft node (every
in-process integration test), or that uses stdio from another thread while
the KV engine writes. A deployed `kv_shard_server` runs one node, and its
persistence and applies are serialized by the node mutex, so it is much less
exposed. It still logs to stderr from other threads, though.
