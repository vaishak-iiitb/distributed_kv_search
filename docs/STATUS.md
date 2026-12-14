# Project status

Last updated: 2026-12-12, at commit `6b51bef` (code), plus the commit that adds this section
(warning fixes in three test files and docs). Started at `f0c951c`.
Every pass count below comes from a generated row in [run-records.md](run-records.md) or in the
linked doc. The file list is in [REPO_TREE.md](REPO_TREE.md).

## Final state (definition of done)

| Item | Result | Evidence |
| --- | --- | --- |
| Clean build, macOS (M1, Apple clang, RelWithDebInfo, `rm -rf build`) | Builds | run-records.md (8c8c6bb `ctest` row) |
| Clean build, Linux (`ubuntu:24.04`, g++ 13, fresh `git clone` of 6b51bef) | Builds; 9 warnings, all in tests (4 of them from this session's new files, fixed after that run) | run-records.md, `Linux aarch64` rows |
| ctest | 47 / 47 macOS (clean tree); 47 / 47 Linux | run-records.md |
| Flake loops | read_after_failover, raft_node_cluster, metadata_group, multi_shard: 20 / 20 each on the final code (macOS). Linux: multi_shard 5 / 5, raft_node_cluster 5 / 5 | run-records.md |
| Sanitizers | ASan+UBSan: ctest 47 / 47, 0 reports. TSan: 0 reports on 12 concurrency tests (raft_transport, raft_node_cluster, client_server, metadata_group, read_after_failover, read_barrier, shard_node, test_client_router, test_raft_group_client, test_wal_stdio, linearizability_cluster, test_line_client) | local run, not script-recorded |
| Fail-before / pass-after tests + docs | Bug D, flag #2, flag B, E, F, #1, #3, `listen_fd_`, G, H, LineClient TIME_WAIT | rows below; docs/phase1, docs/phase3 |
| Chaos + checker + benchmarks from one-line commands | `scripts/run_chaos.sh`, `build/linearizability_checker`, `scripts/run_bench.sh`; generated results committed | [chaos-results.md](chaos-results.md), [benchmarks.md](benchmarks.md) |
| README, interview notes, RESUME | Written from the measured results | [../README.md](../README.md), [interview-notes.md](interview-notes.md), [RESUME.md](RESUME.md) |

## Known limitations

1. ~~No snapshotting or log compaction (Step 6 skipped): the Raft log grows
   forever and is replayed in full on restart. `src/raft/snapshot.{h,cpp}`
   are empty.~~ **Fixed in Phase 5 (M5)**: LSM-checkpoint snapshots every
   10,000 applied entries, log compaction, restart from the newest
   snapshot, and InstallSnapshot for followers behind a leader's compacted
   log ([phase5/snapshots.md](phase5/snapshots.md)). Evidence:
   `log_growth_test`, `snapshot_install_test`, `snapshot_test`, and chaos
   runs with snapshots every 50 entries.
2. No membership changes, data migration or resharding; shard-map changes
   are limited to ones that keep every key's owner and node list.
3. ~~Durability: plain `fsync` (not `F_FULLFSYNC` on macOS) for Raft state;
   the storage engine's WAL is never fsync'd.~~ **Fixed in Phase 5 (M4)**:
   `F_FULLFSYNC` on macOS, directory syncs after create/rename, and a WAL
   sync mode used by the standalone server. LazyFS power loss: Raft group
   50 / 50 and kv_server 50 / 50 lose nothing; kv_server before M4 lost
   every acknowledged write (3 / 3). Cost on this laptop: replicated writes
   31-56x slower than with plain fsync (`KV_FSYNC_MODE=plain` restores the
   old speed and risk). Benchmarks before M4 used plain fsync.
   [phase5/durability.md](phase5/durability.md).
4. ~~Replication: one entry per AppendEntries, no batching; concurrent
   proposals can be reordered and retried (a third of acks were rejections
   with 8 writers, [phase3/append-storm.md](phase3/append-storm.md)).~~
   **Fixed in Phase 5 (M3c)**: per-peer FIFO sends, batches of up to 64
   entries, one request in flight per peer; 0 rejections in
   `group_commit_test` (3,212 before). [phase5/throughput.md](phase5/throughput.md).
5. ~~Client port concurrency capped at 4 per node (`ClientServer` pool); by
   code reading, idle connections could stall it (untested).~~ **Fixed in
   Phase 5 (M3d)**: a thread per connection, capped at 512. Shown first:
   8 idle connections made a 9th client wait past 1 s in 3 / 3 runs on the
   old server (`client_server_idle_test`). [phase5/throughput.md](phase5/throughput.md).
6. Sharding showed no scaling on one 8-core machine (benchmarks.md).
   Diagnosed in Phase 5 (M2, [phase5/sharding-scaling.md](phase5/sharding-scaling.md)):
   not CPU, client or (measurably) disk, but the replication protocol.
   One-entry AppendEntries per proposal, reordered on the way out, so about
   30% were rejected. **M3 fixed the replication part**: 0 rejections, and
   1.5-3.8x throughput in the M2 cells ([phase5/throughput.md](phase5/throughput.md)).
   Sharded vs single group is still only 1.0-1.5x on one 8-core machine
   (9 server processes plus the client); measured on separate machines in M11.
7. ~~A 1-node group never elects itself; follower election timers reset only
   on a successful AppendEntries.~~ Fixed in Phase 5 (M1),
   [phase5/raft-small-fixes.md](phase5/raft-small-fixes.md).
8. Chaos tests drop but never delay or reorder messages, inject no disk
   faults, cover single groups only, and did not catch the readindex-off
   mutant ([chaos.md](chaos.md)).
9. Everything was measured on one machine over loopback.
10. No authentication, TLS or resource limits.
11. SSTable records have no checksum: a flipped bit inside a key or value
    that leaves the lengths valid is returned as data. A table whose footer,
    index or bloom filter is malformed reads as empty (Phase 5 M6, Bug K);
    the engine does not refuse to start, so its data is missing rather than
    reported. [fuzzing.md](fuzzing.md).

## Baseline (Step 0)

| Check | Result | Evidence |
| --- | --- | --- |
| Clean build, macOS (M1, macOS 26.6.2, Apple clang 21, RelWithDebInfo) | Builds. 6 warnings, all unused variables/functions in tests | `rm -rf build && cmake -S . -B build -DCMAKE_BUILD_TYPE=RelWithDebInfo && cmake --build build -j8` |
| Clean build, Linux (`ubuntu:24.04` in Docker, aarch64, g++ 13.3, RelWithDebInfo) | Builds, same warnings | run-records.md, `Linux aarch64` rows |
| `ctest`, macOS | 34 / 34 tests pass | run-records.md |
| `ctest`, Linux | 34 / 34 tests pass | run-records.md |
| `test_hash_ring`, `test_shard_map` (built but NOT registered with ctest) | Both exit 0 when run directly (macOS). Not recorded with the script | to be registered in Step 2 |
| `multi_shard_test` x20 | 20 / 20 macOS, 20 / 20 Linux | run-records.md |
| `read_after_failover_test`, `raft_node_cluster_test`, `metadata_group_test` x20 each | 20 / 20 each (macOS) | run-records.md |
| ThreadSanitizer (macOS, Debug + `-O1`) on `client_server_test`, `raft_transport_test`, `raft_node_cluster_test`, `metadata_group_test`, `shard_node_test`, `read_after_failover_test`, `test_client_router`, `test_raft_group_client` | 16 reports, all one of two known races (below). No other report. Every test's own checks passed; the 6 tests with reports exit 134 because the TSan runtime aborts at exit when it reported something | local run, not script-recorded |
| ASan / UBSan | Not run on the Mac yet | the read-consistency doc says the Raft unit tests were ASan+UBSan clean in a Linux sandbox |

The two TSan races: `listen_fd_` is assigned `-1` in `Stop()` while `AcceptLoop()` reads it to call `accept()`.
`ClientServer::Stop()` at `src/raft/client_server.cpp:78` (8 reports) and `RaftTransport::Stop()` at `src/raft/raft_transport.cpp:103` (8 reports).

## Handoff section 3 versus the repo

The handoff notes were older than the repo. Where they disagree, the repo is what is recorded here.

| Item in the handoff | What the repo shows |
| --- | --- |
| Bug D (`match_index` inflation) open; `stale_ack_commit_test` failing and unregistered | **Fixed in `f72d767`.** `AppendEntriesResponse` carries `match_index` (follower sets `prev_log_index + entries.size()`, `state_machine.cpp:226`; leader clamps and takes the max, `:247-255`). `stale_ack_commit_test` and the new `ack_match_index_test` are registered and pass. The failing-before run was done in a Linux sandbox (read-consistency.md, section D), **not yet repeated on the Mac**. |
| `read_after_failover_test.cpp` holds the wrong content | **Fixed in `ea34619`.** 159 lines, prints `read_after_failover_test: all checks passed`, ~6 s per run. It stops nodes in-process (no SIGKILL); its own header says it can pass spuriously but not fail spuriously. **No recorded mutation check yet** (barrier disabled -> test fails). |
| Doc named `read_consistency.md` (underscore) | Renamed in `ea34619`. Only `docs/phase3/read-consistency.md` exists and nothing in the repo references the underscore name. The committed file is the current version; an uncommitted copy with a stale duplicate was removed in `5826d25`. |
| `ctest` 32 / 32 | 34 / 34 (the two Bug D tests were added). |
| Flag B: deposed leader can serve stale reads | Still open. `GetFromLeader` checks only the no-op barrier. |
| Flag #1: one in-flight op per `client_id` | Still open. Apply-time dedup drops any `sequence_num <= last applied` for that client (`persistent_node.cpp:52-72`), so out-of-order arrivals are dropped. Whether the router ever has two ops in flight per client is not verified. |
| Flag #3: publish is read-modify-write | Still open. `MetadataClient::Publish` fetches, compares versions on the client, then writes (`metadata_client.cpp:68-106`). |
| `listen_fd_` TSan race in `ClientServer::Stop()` | Confirmed on the Mac, and **also in `RaftTransport::Stop()`**. |
| Live map refresh in `ShardNode` | Not built. |
| Stubs: `snapshot.*`, `test/chaos/*`, `bench/benchmark_main.cpp` | All empty (0 lines). **Also empty and not in the handoff:** `src/sharding/metadata_service.{h,cpp}`, `docs/design.md`, `README.md`. |
| Stray committed scratch files (`demo2.map`, `test_sstable_scratch.sst`) | `demo2.map` is not tracked. Still tracked: `demo.map`, `test_sstable_scratch.sst`, `test_memtable_scratch.log`, `test_sstable_wal_scratch.log`. To remove in Step 2. |

## Other findings

- Phase 5 (M6): the original `test_sstable` cases use `assert`, which the
  `RelWithDebInfo` CI build compiles out (`NDEBUG`). New cases use an
  always-on `REQUIRE`; the old ones are not converted yet ([fuzzing.md](fuzzing.md)).

- `tools/flake_loop.sh` (records to `docs/phase3/flake-loop-log.md`) overlaps with the new `scripts/record_run.sh`. Its one recorded row (2026-10-20, `ea34619`, uncommitted tree, 20 / 20) predates the Bug D fix.
- Several test binaries leave scratch state (`*.kv/`, `*.log`, `*.state`) in the directory they run in; a lot of it sits untracked at the repo root from earlier runs outside `build/`.

## Progress by step

| Step | State | Evidence |
| --- | --- | --- |
| 0 Baseline | Done | this file, run-records.md, REPO_TREE.md |
| 1 Bug D | Done. Replayed on the Mac from the pre-fix commit: fail -> fix in 3 pieces -> pass, ending at code identical to `f72d767`. Full suite clean under ASan+UBSan, including the 9 child processes of `multi_shard_test` | [phase3/bug-d-replay.md](phase3/bug-d-replay.md), run-records.md |
| 2 Test suite and docs | Done. `test_hash_ring`/`test_shard_map` registered; scratch files untracked, `.gitignore` covers test leftovers and build dirs; `demo.map` moved to `examples/`. Mutation checks: `read_after_failover_test` catches the pre-fix flag #2 code 20 / 20 but barrier-only removal just 1 / 20, so a deterministic `read_barrier_test` was added (built on a new `RaftNode` fault-injection drop filter). | [mutations.md](mutations.md), run-records.md |
| 3 ReadIndex (flag B) | Done. A leader serves a read only after a majority answers, in its term, an AppendEntries sent after the read arrived (`read_round` echoed on the wire), and after applying up to the commit index seen at arrival. Before: the partitioned old leader returned the overwritten value in 3 / 3 in-process trials, and 2 / 10 real-process runs. After: 20 / 20 for both, plus 20 / 20 for the 6 other concurrency tests. TSan shows only the known `listen_fd_` races; ASan+UBSan clean. | [phase3/read-consistency.md](phase3/read-consistency.md) section B, mutations.md, run-records.md |
| 4 Live map refresh | Done. Shard nodes poll the metadata group (default 1 s) and switch to a newer map only if every key keeps its owner and their shard's node list is unchanged; otherwise they keep the current map and log one ERROR line per refused version. `multi_shard_test` phase 3 checks it with real processes under write load. A flake found on the way was ephemeral-port exhaustion in the test client (14.7k TIME_WAIT sockets), not the refresh; after pacing the writer: `multi_shard_test` 20 / 20 (peak 8.6k TIME_WAIT), `shard_node_test` and `test_map_update` 20 / 20 each. TSan shows only the known `listen_fd_` races; ASan+UBSan clean, 0 child reports. | [phase3/live-map-refresh.md](phase3/live-map-refresh.md), run-records.md |
| Bug F (found in Step 5) | Fixed. `Wal::Append` called `fflush(nullptr)`, which flushed nothing of the fstream-based WAL but locked every stdio FILE, and deadlocked against Raft persistence's fopen/fclose in other threads (`metadata_group_test` hung in a Group destructor). Call removed. `test_wal_stdio`: 0 / 5 before, 20 / 20 after. | [phase1/wal-fflush-deadlock.md](phase1/wal-fflush-deadlock.md), run-records.md |
| 5 Flags #1, #3 | Flag #3 done: `Publish` writes through PUTV, a version max-register decided at apply time (not CAS: CAS is not safe under this codebase's full-log replay on restart, `scripts/replay_model.py`), then reads back. Concurrent-publish test: 0 / 3 before (2-8 "winners" per round, lower versions overwriting higher), 20 / 20 after. `kv_admin publish` refuses unsafe maps (exit 5). Flag #1: one in-flight request per client_id is enforced by `RaftGroupClient`'s mutex; a shared client loses 0 of 320 writes, and the same workload with 8 requests in flight under one client_id loses 18-47 of 320. Mutations: 3 written, all caught by at least one test. ctest 42 / 42, loops 20 / 20 (metadata_group, test_metadata_client, apply, client_server, multi_shard). TSan: only the `listen_fd_` races (fixed next); ASan+UBSan clean. | [phase3/atomic-publish.md](phase3/atomic-publish.md), [phase3/one-request-in-flight.md](phase3/one-request-in-flight.md), mutations.md |
| 5 `listen_fd_` race | Fixed, differently from the handoff's suggestion: on macOS `shutdown()` of a listening socket fails and does not wake `accept()` (`test/repro/accept_wakeup.cpp`), so the accept thread now polls the socket plus a wake-up pipe, and `Stop()` signals, joins, then closes. TSan: 4 tests with 2-5 reports each before, 11 tests with 0 reports after. Loops 20 / 20: raft_transport, client_server, raft_node_cluster, metadata_group, shard_node, multi_shard. One unexplained 4-run failure burst of `raft_transport_test` right after the change, not reproduced since (documented). | [phase3/accept-shutdown.md](phase3/accept-shutdown.md), run-records.md |
| Bug E (found in Step 2) | Fixed. A `GET` whose leader stepped down while it waited was answered from local state (stale). Non-leaders now always redirect. `read_barrier_test`: 0 / 3 before, 20 / 20 after. | [phase3/read-consistency.md](phase3/read-consistency.md) section E |
| 6 Snapshotting (optional) | Not done; it is a known limitation. The Raft log grows without bound, and on restart the whole log is applied again on top of the persisted KV state. Restart time and disk use grow with the number of writes ever made. | this file, "Known limitations" |
| 8 Linearizability checker | Done. Wing & Gong search with Lowe's memoization, per-key registers, ambiguous writes optional. Validated by hand-built histories, 400 random linearizable histories (all accepted) and 100+ corrupted ones (all rejected). Checker mutants: 2 killed, 1 equivalent. `linearizability_cluster_test` rejects the deposed-leader history with ReadIndex patched out (5 / 5) and accepts it with ReadIndex. | [chaos.md](chaos.md), mutations.md |
| 7 Chaos tests | Done. `network_partition` (5 in-process nodes: partitions, one-way and 25% loss, crash-restart, clock skew via `RaftNodeConfig::clock_rate`) and `node_kill` (5 processes: SIGKILL minority or majority, SIGSTOP). `scripts/run_chaos.sh <seed> <seconds>`. Campaign at 2d03112: seeds 1-5 × 120 s × 2 tests, 10 / 10 linearizable, 13-20k operations and 38-43 faults per run. Runs where too few operations succeed are now INCONCLUSIVE (exit 3), not a pass. The readindex-off mutant survives both chaos tests (2 / 2 each); only the targeted cluster test catches it. | [chaos.md](chaos.md), [chaos-results.md](chaos-results.md), mutations.md |
| Bug G (found in Step 7) | Fixed. In a 5-node group each node's 4 inbound connections took all 4 transport pool threads, so the node could not send at all. The first chaos campaign: `node_kill` never got a write in 4 / 5 seeds, and `network_partition` had all-ambiguous histories. Readers now get their own threads. `raft_transport_test` 0 / 5 -> 20 / 20; new 5-node commit test 0 / 5 (0 of 40 writes) -> 20 / 20; TSan 0 reports. | [phase3/transport-starvation.md](phase3/transport-starvation.md) |
| LineClient TIME_WAIT | Fixed. After a complete exchange LineClient closes with RST (`SO_LINGER {1,0}`). 30,000 round trips: 13,625 failures and 16,375 TIME_WAIT before, 0 and 0 after. `test_line_client` 0 / 3 -> 20 / 20; multi_shard, shard_node, deposed_leader_process 20 / 20. | [phase3/line-client-linger.md](phase3/line-client-linger.md) |
| Bug H (found in Step 9) | Fixed. Stale and duplicate success acks resent entries, so an AppendEntries storm grew under write load (8 writers: about 160 AppendEntries per commit, p50 15-18 ms). Only acks that advance `match_index` send again. After: 5.8 per commit, p50 1.6 ms, about 10x the commits. `ack_resend_test` 0 / 3 -> 20 / 20; read_after_failover, raft_node_cluster, metadata_group, linearizability_cluster, multi_shard 20 / 20 each; TSan 0. | [phase3/append-storm.md](phase3/append-storm.md) |
| Bug I (found in Phase 5, M3b) | Fixed. After a crash left a torn record at the end of the Raft log, new records were appended AFTER the torn bytes, so on the next restart replay stopped at the torn record and every later record, though fsync'd and acknowledged, was unreadable. A committed entry could be lost. Replay now remembers where the last good record ends and the first append cuts the file back to it. `persistence_test` 2 of 4 records -> 4 of 4; mutation `torn-tail-not-cut` killed 3 / 3 by `persistence_test` and `persistent_node_test`. | [phase5/torn-tail.md](phase5/torn-tail.md) |
| M3b group commit (Phase 5) | Done. The leader writes an entry under the node mutex and fsyncs outside it. Concurrent proposals share one fsync. The leader counts its own copy toward a majority only once that copy is durable (Raft thesis §10.2.1, `self_durable_index`). A follower does one fsync per AppendEntries, not one per entry. `group_commit_test` with a 2 ms fsync, 16 threads × 100 writes: single-node group 1.00 -> 0.12 fsyncs per proposal; 3-node leader 1.00 -> 0.99, held back by one-entry AppendEntries (M3c). Mutations: `group-sync-plain-mutex` and `leader-counts-undurable-copy` killed 3 / 3; `group-sync-own-records-only` survived (practically equivalent). 8 tests 20 / 20, TSan clean. | [phase5/throughput.md](phase5/throughput.md) |

## Observations not acted on

- A follower restarts its election timer only on a SUCCESSFUL AppendEntries
  (`RaftNode::ResetElectionTimerIfWarranted`). Raft's Figure 2 restarts it on
  any AppendEntries from the current leader. A follower whose log is behind
  can therefore start an election while the leader is still backing up
  `next_index`. Liveness only; left as is (no unrelated Raft changes). Found
  while building `read_barrier_test`. **Fixed in Phase 5 (M1b)**,
  [phase5/raft-small-fixes.md](phase5/raft-small-fixes.md).
- `LineClient` uses one TCP connection per request, so each request leaves
  one ephemeral port in TIME_WAIT for 30 s on macOS. A single client
  process tops out at about 540 new connections per second before
  `connect()` fails, and it reports that failure as "no response". Found
  while making `multi_shard_test` phase 3 reliable
  ([phase3/live-map-refresh.md](phase3/live-map-refresh.md)). Not changed:
  persistent connections are a client redesign. The Step 9 benchmarks have
  to account for it. **Fixed in Phase 5 (M3d)**: `RaftGroupClient` keeps
  one connection per node; 2,000 writes open 1 connection (2,000 before),
  measured against the real server by `client_server_idle_test`.

- The storage WAL (`src/storage/wal.cpp`) flushes to the OS but never
  fsyncs, although its header used to say it did (corrected). A record
  survives a process crash, not a power loss. Under Raft this is covered:
  the Raft log is fsync'd and is applied again in full on restart. The
  standalone Phase 1 server has no such cover. Not changed here: adding
  fsync is a durability and throughput decision for the benchmarks step. **Fixed in Phase 5 (M4)**: the standalone
  server's engine syncs every WAL write (`WalSync::kEveryWrite`); on LazyFS
  it lost every acknowledged write in 3 / 3 power losses before, none in
  50 / 50 after ([phase5/durability.md](phase5/durability.md)).

- A 1-node Raft group never elects itself: `handle()` checks for an
  election win only when a `RequestVoteResponse` arrives
  (`state_machine.cpp`), and a lone candidate receives none. Every
  deployment here has 3 or 5 nodes, so this is a liveness gap for a
  configuration nobody uses. Not changed (`state_machine.cpp` stays
  minimal). Found while writing `clock_skew_test`. **Fixed in Phase 5
  (M1a)**, [phase5/raft-small-fixes.md](phase5/raft-small-fixes.md).

## What this means for the work order (written at Step 0)

- **Step 1 (Bug D)** is done in code. What is left is evidence on this machine: show the proof tests failing with the fix reverted (a mutation run), then passing. The 20 / 20 flake loop is already recorded.
- **Step 2** shrinks to: mutation check for `read_after_failover_test`, register `test_hash_ring` / `test_shard_map`, untrack the scratch files and tighten `.gitignore`. The doc rename is done.
- Steps 3-10 are unchanged.
