# A sharded, Raft-replicated key-value store, and what testing it found

A distributed key-value store in C++17 with no third-party dependencies
(only pthreads). It has an LSM storage engine, Raft replication with
linearizable reads (a leader no-op plus ReadIndex), and sharding across
several Raft groups coordinated by a Raft-replicated metadata service.
It also includes the tools used to check it: a linearizability checker,
two chaos tests, mutation checks for every correctness fix, and a
closed-loop benchmark.

Most of this document is about evidence. Every pass count, measurement and
benchmark number below comes from a script-generated table in `docs/`, and
the limitations section is as important as the features.

## 1. What it provides

- **Single-key GET / PUT / DELETE, linearizable** within a Raft group and
  therefore per key across shards. There are no multi-key operations or
  transactions.
- **Exactly-once writes per client.** Each client tags writes with
  `(client_id, sequence_number)`. The state machine drops a duplicate at
  apply time, so retrying a timed-out write at the next leader cannot apply
  it twice. A client must have at most one request in flight per
  `client_id`, and `RaftGroupClient` enforces that with a mutex
  ([docs/phase3/one-request-in-flight.md](docs/phase3/one-request-in-flight.md)).
- **Fault tolerance** of a minority of nodes per group (1 of 3, 2 of 5),
  with automatic leader election and client redirection.
- **Sharding** with consistent hashing (virtual nodes) over a versioned
  shard map stored in its own Raft group. The map is published atomically,
  and shard nodes refuse keys they do not own (`WRONG_SHARD <version>`).

## 2. Design

```
 client ── ClientRouter ── RaftGroupClient ── LineClient ──TCP──┐
            │ (shard map from the metadata group)               │
            ▼                                                   ▼
   kv_metadata_server ×3                     kv_shard_server ×3 per shard
   (a Raft group holding the map)            ClientServer  (client port)
                                             RaftNode      (driving thread, timers,
                                                            ReadIndex, commit waits)
                                             RaftTransport (Raft port, TCP)
                                             PersistentRaftNode (fsync'd term/vote + log,
                                                            dedup, apply)
                                             handle(): pure Raft state machine
                                             KVEngine: memtable, WAL, SSTables
                                                       with bloom filters, compaction
```

**Raft as a pure function.** The protocol is
`handle(state, from, event) -> {messages, entries to apply}`, with no I/O
(`src/raft/state_machine.cpp`). `FakeCluster` drives it deterministically
with random message delivery for property tests. Persistence, threads,
timers and sockets are layered on top. Most Raft bugs here were reproduced
first against this pure function.

**Reads.** A new leader appends a no-op of its term. Reads wait until it is
committed and applied (otherwise a just-elected leader can miss
acknowledged writes). A leader then serves a read only after a majority
answers, in its term, an AppendEntries sent after the read arrived
(ReadIndex, with a `read_round` echoed on the wire). No leases, so no
assumption about clock drift. Non-leaders never answer from local state;
they redirect.

**Recovery.** `last_applied` is not persisted. On restart the whole Raft log
is applied again on top of the persisted KV state, which requires every
command to give the same result when re-applied. This is why the atomic
shard-map publish uses a version max-register (PUTV) instead of
compare-and-swap. CAS is not safe under full-log replay
([docs/phase3/atomic-publish.md](docs/phase3/atomic-publish.md),
`scripts/replay_model.py`).

**Transport.** One TCP connection per peer and direction. Each inbound
connection has its own reader thread, and sends run on a small pool.
Clients use one TCP connection per request, closed with RST after a
complete exchange so that a busy client does not exhaust ephemeral ports.

## 3. How it was checked

| Layer | What | Where |
| --- | --- | --- |
| Pure Raft | Unit and property tests over `FakeCluster` (random delivery, invariants checked after every step) | `test/unit/raft/` |
| Processes | 12-process integration test: 3 metadata + 3 shards × 3, SIGKILL of leaders, live map refresh | `multi_shard_test`, [docs/phase3/integration-testing.md](docs/phase3/integration-testing.md) |
| Mutations | Every correctness fix has a patch that removes it, and a test that must catch it. The table records the ones that are not caught, too | [docs/mutations.md](docs/mutations.md) |
| Linearizability | Wing & Gong search with memoization, per key, ambiguous writes optional. Validated on known, random and corrupted histories and by mutating the checker | [docs/chaos.md](docs/chaos.md) |
| Chaos | 5-node groups under partitions, one-way and random loss, crash-restart, clock skew (in process); SIGKILL and SIGSTOP of real processes. Histories are judged by the checker | [docs/chaos.md](docs/chaos.md), [docs/chaos-results.md](docs/chaos-results.md) |
| Flakiness | Concurrent tests run 20 times in a row; the real pass count is recorded | [docs/run-records.md](docs/run-records.md) |
| Sanitizers | ThreadSanitizer and ASan+UBSan on the concurrency tests | [docs/STATUS.md](docs/STATUS.md) |

Current state: 47 ctest tests pass. The last chaos campaign (seeds 1-5 ×
120 s × 2 tests) gave 10 / 10 linearizable histories, each of 13-20
thousand operations under 38-43 faults.

## 4. Bugs found, and how

Every fix below has a test that fails before it and passes after it.

| Bug | Found by | Effect | Doc |
| --- | --- | --- | --- |
| D: `match_index` inflation | Code review against Raft's Figure 2 | A leader could commit an entry only it had | [read-consistency.md](docs/phase3/read-consistency.md) §D, [bug-d-replay.md](docs/phase3/bug-d-replay.md) |
| Flag #2: reads after failover | `multi_shard_test` (failed 11 / 11) | A new leader returned NOT_FOUND for acknowledged writes | read-consistency.md §A |
| Flag B: deposed leader reads | Design review; demonstrated by a test | A partitioned old leader served stale reads | read-consistency.md §B |
| E: read outliving leadership | Building a test while mutation-testing the read barrier | A GET was answered from local state after its leader stepped down | read-consistency.md §E |
| F: `fflush(nullptr)` deadlock | `metadata_group_test` hang + `sample` | The WAL deadlocked against stdio in other threads | [wal-fflush-deadlock.md](docs/phase1/wal-fflush-deadlock.md) |
| Flag #3: non-atomic map publish | Concurrent-publish test (0 / 3) | Two publishers could both "win"; versions went backwards | [atomic-publish.md](docs/phase3/atomic-publish.md) |
| `listen_fd_` race | ThreadSanitizer | Stop closed a socket another thread was accepting on | [accept-shutdown.md](docs/phase3/accept-shutdown.md) |
| Port exhaustion | A flaky test, then a failed `git push` | 16k TIME_WAIT sockets; requests failed as "no response" | [line-client-linger.md](docs/phase3/line-client-linger.md) |
| G: transport starvation | Chaos campaign | Every 5-node group went mute: readers held all send threads | [transport-starvation.md](docs/phase3/transport-starvation.md) |
| H: AppendEntries storm | Benchmark (8 writers 45x slower than 1) | Stale acks kept resending; ~160 messages per commit | [append-storm.md](docs/phase3/append-storm.md) |

Two lessons came up more than once:

- A test is not evidence until it has been seen to fail against a broken
  version of the code. One test caught a removed read barrier in only 1 of
  20 runs.
- A chaos test can pass vacuously. Before Bug G was fixed, two chaos runs
  reported "linearizable" when every operation had timed out. Such runs are
  now reported as INCONCLUSIVE.

## 5. Performance

On one Apple M1 (8 cores), Release build, over loopback. Closed loop with 8
client threads, 10,000 keys, 100-byte values, 5 runs per cell, interleaved.
Full tables, variance and charts:
[docs/benchmarks.md](docs/benchmarks.md), generated from
[docs/benchmarks.csv](docs/benchmarks.csv) by `scripts/run_bench.sh`.

| Configuration (uniform keys) | 100% read | 50/50 | 100% write | write p50 / p99 |
| --- | --- | --- | --- | --- |
| Storage engine alone (no network, no Raft) | 507,502 ops/s | 58,958 | 147,508 | 4 us / 908 us |
| 3-node Raft group | 10,747 | 5,832 | 4,302 | 1.65 ms / 4.15 ms |
| 5-node Raft group | 7,797 | 4,009 | 2,837 | 2.59 ms / 7.73 ms |
| 3 shards × 3 nodes, via the router | 8,359 | 6,576 | 4,171 | 1.51 ms / 9.54 ms |

What the measurements say:

- **ReadIndex costs about 11x** in this setup: 38,855 ops/s at p50 184 us,
  against 424,954 ops/s at p50 2 us for an unsafe local read on the same
  in-process leader. The local read is measured only to put a price on
  ReadIndex.
- **fsync is not the bottleneck on this Mac**: fsync on and off are within
  run-to-run noise. macOS `fsync` does not flush the drive cache
  (`F_FULLFSYNC` would), so this says little about a real durable-write cost.
- **Sharding did not scale on one machine.** From 8 to 32 client threads,
  latency rose and throughput did not, for one group and for three shards.
  At 32 threads three shards gave 1.2x one group. The bottleneck was not
  investigated. Candidates are 12 server processes and 32 client threads
  sharing 8 cores, the client's connection per request, and each node's
  4-thread client pool.
- **Writes are slower than reads, and 5 nodes are slower than 3**, as Raft
  predicts: a write needs a majority round plus fsync; 5 nodes need 3 acks.
- The engine is slower at 50/50 than at either 100% read or 100% write. The
  cause was not investigated.

## 6. Limitations

- **No snapshotting or log compaction.** The Raft log grows forever, and a
  restart replays all of it, so restart time and disk use grow with the
  number of writes ever made. (`src/raft/snapshot.{h,cpp}` are empty
  placeholders.)
- **No membership changes.** Group membership is fixed by the shard map.
  The map may change only in ways that keep every key's owner and every
  shard's node list; anything else is refused. There is no data migration
  or resharding.
- **Durability.** Raft's term, vote and log are fsync'd, but with plain
  `fsync`, which on macOS does not force the drive cache. The storage
  engine's own WAL is flushed to the OS, never fsync'd. It survives a
  process crash, and under Raft the log covers it, but the standalone
  Phase 1 server has no such cover.
- **Replication throughput.** Each AppendEntries carries at most one entry
  (no batching). Concurrent proposals can arrive out of order and be
  rejected and retried. A follower that is far behind catches up one entry
  per round trip.
- **Client concurrency per node** is capped by a 4-thread pool on the client
  port (both servers use `ClientServer`'s default). Reading the code, four
  clients holding idle connections would stall a node's client port. This
  was not tested.
- **Liveness corners.** A 1-node group never elects itself. A follower
  restarts its election timer only on a successful AppendEntries.
- **Testing scope.** Everything ran on one machine over loopback. The chaos
  tests drop messages but never delay or reorder them, inject no disk
  faults, and cover single Raft groups, not the sharding layer. They did
  not catch a deliberately removed ReadIndex (a targeted test does). A
  "linearizable" verdict covers that history only.
- **No security.** There is no authentication, no TLS, and no input limits
  beyond the line protocol's parser.

## 7. Reproducing

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=RelWithDebInfo && cmake --build build -j8
cd build && ctest                                   # 47 tests
./multi_shard_test .                                # 12 real processes
../scripts/run_chaos.sh 1 120                       # both chaos tests -> docs/chaos-results.md
cd .. && scripts/run_bench.sh 5 10 8                # benchmarks -> docs/benchmarks.{csv,md}
scripts/record_run.sh docs/run-records.md 20 -- build/raft_node_cluster_test   # flake loop
scripts/mutation_check.sh test/mutations/readindex-off.patch 5 linearizability_cluster_test
```

Tested on macOS (Apple clang) and Linux (`ubuntu:24.04`, g++ 13).

## 8. Where things are

- `src/storage/`: LSM engine. `src/raft/`: Raft, transport, client
  server. `src/sharding/`: shard map, hash ring, router, metadata service,
  shard node. `src/net/`: thread pool, line client, accept helper.
- `test/unit`, `test/integration`, `test/chaos`, `test/repro` (standalone
  reproductions), `test/mutations` (fix-removing patches), `bench/`.
- [docs/STATUS.md](docs/STATUS.md): the step-by-step record of what was done
  and the evidence for each step. [docs/REPO_TREE.md](docs/REPO_TREE.md):
  the file list. `docs/phase1/`: the storage engine's components.
  `docs/phase3/`: one document per bug or design decision.
