# Throughput work (Phase 5, M3)

M3 is four changes, each measured on its own with `scripts/run_bench.sh`:

- M3a: counters
- M3b: group commit
- M3c: batched AppendEntries
- M3d: persistent client connections

This doc grows one section per step.

## M3a. Counters and the STATS command

Every node keeps a set of counters (`src/raft/node_counters.h`). Each one
only grows. Each is a relaxed atomic, incremented where the work happens:

| Counter | Incremented in |
| --- | --- |
| `fsyncs` | `TermVoteStore::Save`, `PersistedLogStore::AppendBatch` / `SyncAppended` / `Rewrite`, after a successful fsync |
| `log_records_written`, `log_writes` | `PersistedLogStore::AppendBatch`: records, and `write()` calls (one per batch since M3b) |
| `proposals` | `PersistentRaftNode::Propose`, after the entry is persisted |
| `entries_applied` | `PersistentRaftNode::ApplyCommitted`, per entry, including the leader's no-ops |
| `append_entries_sent`, `append_entries_empty`, `entries_sent` | `RaftNode::SendTo`, the one path every outgoing AppendEntries takes |
| `read_rounds` | every ReadIndex broadcast (`StartReadRoundLocked` and the heartbeat tick) |
| `client_requests`, `client_connections` | `ClientServer` |

`STATS` on a node's client port returns them on one line:

```
STATS role=Leader fsyncs=7 log_records_written=5 log_writes=5 proposals=5 entries_applied=5 append_entries_sent=31 ...
```

The counters are read without a lock, so one STATS line is not an atomic
snapshot. Each value is exact when it is read.

`kv_bench` reads the counters of every node on the write path at the start
and at the end of the measured window. It adds three columns to its CSV:

- `fsyncs_per_write`: fsyncs on all replicas per proposed write. Before M3b
  this is about one per replica, so about 3 for a 3-node group.
- `appends_per_write`: AppendEntries sent, heartbeats included, per write.
- `entries_per_append`: entries per non-empty AppendEntries. Before M3c this
  is exactly 1.

`client_server_test` checks STATS on a leader and on a follower. Without
the command, the test's STATS checks fail, because the node answers `ERROR`
to the unknown verb.

## M3b. Group commit

### What changed

Before M3b, a proposal wrote its log entry and fsync'd it while holding the
node mutex. N concurrent proposals cost N fsyncs, one after another. While
each fsync ran, nothing else could run: no acks, no heartbeats, no reads.

Now:

- `PersistedLogStore` keeps the log file open. `AppendBatch(entries, sync)`
  writes any number of records with one `write()`, and fsyncs only if
  `sync` is set. `SyncAppended()` fsyncs everything written so far.
- A leader's `Propose*AndWait` writes the entry under the node mutex and
  sends it to the followers. Then it calls `SyncLog()` outside the mutex.
  One fsync covers every record written before it started. Callers that
  arrive while an fsync is running wait for it to end, then check again.
  If that fsync did not cover them, one of them starts the next fsync,
  which covers all of them.
- Raft thesis §10.2.1 allows the leader to send entries before its own
  fsync, but not to count its own copy toward a majority until that copy is
  durable. `RaftState::self_durable_index` holds how far the copy is
  durable. `maybe_advance_leader_commit` counts the leader only up to that
  index. `on_leader_log_durable` re-runs the commit rule once an fsync
  finishes. The pure-core tests are in `durable_commit_test`.
- A follower still fsyncs before it acks. It now does one fsync for all of
  a request's entries, not one per entry.
- A torn batch is a torn tail (Bug I, [torn-tail.md](torn-tail.md)). Every
  record in a batch has its own checksum, so replay keeps the whole records
  before the cut. `persistence_test` covers this: it cuts a 3-record batch
  inside the second record and checks that replay keeps exactly the first.

#### The first version did not share fsyncs

The first version serialised the fsyncs with a plain mutex: take the
mutex, return if already covered, otherwise fsync. Under load it barely
shared fsyncs. On a single-node group with a 2 ms fsync it did 0.79 and
0.67 fsyncs per proposal in two runs.

A sample profile showed why. 15 of the 16 proposer threads spent about 93%
of their time waiting for that mutex. A macOS mutex is not FIFO. A thread
whose record an fsync had already covered could lose the mutex to a
newcomer and then wait out the newcomer's whole 2 ms fsync before it could
return. While it waited it was not proposing, so few records were ready
for each fsync.

The fix is a condition variable. Every fsync that finishes wakes all
waiters at once. Each covered waiter returns immediately, and each fsync
covers everything written up to the moment it starts.

Mutations ([mutations.md](../mutations.md)):

- `group-sync-plain-mutex` puts the plain mutex back. `group_commit_test`
  kills it in 3 of 3 runs: the single-node case gets 0.84, 0.88 and 0.91
  fsyncs per proposal, and the check `fsyncs * 2 < proposals` fails.
- `leader-counts-undurable-copy` makes the leader count its own copy up to
  `last_index` before that copy is durable. `durable_commit_test` kills it
  in 3 of 3 runs.
- `group-sync-own-records-only` SURVIVED all 3 runs of `group_commit_test`.
  With this mutation, an fsync covers only the records written when its
  caller arrived, not the ones written until the fsync starts. The gap
  between those two moments is a few microseconds, so in practice it is
  not a different program. Its row stays in mutations.md as a mutation
  this test does not detect.

### Results

`group_commit_test` runs 16 threads × 100 `ProposePutAndWait` with a 2 ms
delay added before every Raft fsync (`KV_TEST_FSYNC_DELAY_US`, test-only),
which stands in for a slow disk:

| Group | fsyncs per proposal, before M3b | after M3b |
| --- | --- | --- |
| 1 node | 1.00 (1,600 of 1,600, 3 runs) | 0.12 (200 of 1,600, 3 runs) |
| 3 nodes, leader | 1.00 (1,600 of 1,600, 3 runs) | 0.99 (1,585–1,586 of 1,600, 3 runs) |

"Before" is this same test built against cddfc0e, the commit before M3b.
On that build the single-node check `fsyncs * 2 < proposals` fails in all
3 runs. After M3b the single-node case does exactly 200 fsyncs: one per
round of 16 concurrent proposals, every one of them covered by a single
fsync.

`group_commit_test`, `durable_commit_test`, `persistent_node_test`,
`single_node_test`, `raft_node_cluster_test`, `read_after_failover_test`,
`metadata_group_test` and `multi_shard_test` each passed 20 of 20 runs on
the M3b tree ([run-records.md](../run-records.md)). Under ThreadSanitizer,
`scripts/run_tsan_tests.sh` passes all 17 listed tests with no reports (persistence_test, whose new SyncAppended case runs 8 threads, was added and run on its own).
`group_commit_test` and `durable_commit_test` are now on that list.

On a 3-node group the leader's fsyncs barely overlap. M2 found the reason
([sharding-scaling.md](sharding-scaling.md)): every proposal sends its own
one-entry AppendEntries, the sends get reordered, and each follower fsyncs
before it acks. Followers can therefore commit only about one entry per
follower fsync. So commits arrive about one per fsync, and the leader's
next fsync seldom has more than one new record to cover. The test checks
only that the leader does at most one fsync per proposal, and prints the
ratio. Batching AppendEntries (M3c) is what lets the followers keep up, so
its numbers go here once M3c is done.

The other checks in `group_commit_test` hold in both groups. All 1,600
writes commit. Every write reaches every node. After all nodes restart,
the writes are still readable through `GetFromLeader`, so deferring the
fsync lost nothing that had been acknowledged.

## M3c. Ordered, batched AppendEntries

### The problem (M2)

M2 found what limits a replicated write ([sharding-scaling.md](sharding-scaling.md)).
It was not CPU, the client or fsync. It was the leader's AppendEntries
reaching followers out of order:

- `RaftTransport::Send` queued each message as a task on a shared
  4-thread pool. Which task took the outbound lock first was up to the
  scheduler, so two messages to the same peer could go out in either
  order. `raft_transport_test` sends 2,000 messages to one peer: on the
  old transport, 282, 322 and 323 of them (3 runs) arrived after a later
  one.
- Every `propose()` broadcast its own one-entry AppendEntries. Every ack
  that advanced `match_index` sent the entry at `next_index` again. So
  each follower got about two one-entry requests per entry, often out of
  order. It rejected the ones whose `prev_log_index` it did not have yet,
  and the leader backed off and re-sent.

### What changed

1. **One FIFO queue per peer** (`RaftTransport`). Each peer has a queue of
   encoded frames and one sender thread. The thread dials the peer, then
   writes everything queued in one `write()`. `Send()` encodes the message,
   queues it and returns. The shared pool and the global outbound lock are
   gone. A queue to a peer that is down holds at most 4,096 frames, and
   when it is full the oldest is dropped. Raft tolerates lost messages; an
   unbounded queue it does not.
2. **Sends happen under the node mutex** (`RaftNode`). Messages are queued
   in the order the log changed. That is the order the peer will receive
   them, because each queue is FIFO and TCP keeps order.
3. **Batching, one request in flight per peer** (pure core,
   `state_machine.cpp`).
   - `build_append_entries(state, next)` carries entries
     `[next, ...]`, up to `max_batch_entries` (64) and `max_batch_bytes`
     (1 MiB of commands). It always carries at least one entry if any
     are left.
   - A peer is in `RaftState::in_flight` from when a request with entries
     is sent to it until a reply that answers that request: a failure, or
     a success that advances `match_index`.
   - `propose()` sends only to peers with nothing in flight. Entries
     proposed meanwhile go out together when the outstanding request is
     answered.
   - A lost request or reply leaves the peer in `in_flight`. The next
     heartbeat, which RaftNode now builds with the same
     `build_append_entries`, carries a batch, and its reply resumes
     sending.
   - Right after an election the leader does not know every peer yet,
     because `next_index` is filled in from each peer's first reply.
     Until it does, `propose()` broadcasts the one new entry as before.

Two existing tests asserted the old behaviour and were changed:

- `ack_resend_test`: an advancing ack now sends every entry from
  `next_index` (3 in the test), not one. A second case with
  `max_batch_entries = 1` keeps the old one-entry check.
- `backtrack_test`: in the "far-behind follower" case, the request to
  node 2 is dropped, so node 2 stays in flight and the next proposal
  sends it nothing. The test now delivers one heartbeat, as RaftNode
  would, after checking that node 2 is stuck in flight. Its final check
  (node 2's log equals the leader's) is unchanged.

New tests:

- `batching_test`, on the pure core:
  - the batch caps: exactly at the entry cap, one byte short of the byte
    cap, and a single entry over the byte cap that still goes alone
  - a proposal while a request is in flight sends nothing
  - one answer sends everything proposed meanwhile
  - a stale ack does not clear `in_flight`
  - a new leader starts with nothing in flight
  - 200 random 5-node runs with reordering, dropped messages, random
    batch caps (1-8) and heartbeats; every one ends with all logs equal
    and everything committed
- `raft_transport_test`: `test_sends_to_one_peer_arrive_in_send_order`.

### Results

`group_commit_test`, 3-node group, 16 threads × 100 writes, 2 ms fsync.
The leader's counters for the measured writes:

| | M3b (eafd77c), 1 run | M3c, 5 runs |
| --- | --- | --- |
| AppendEntries rejected | 3,212 | 0 |
| AppendEntries sent | 9,858 | 419–567 |
| entries per AppendEntries | 1.00 | 10.2–12.9 |
| leader fsyncs per proposal | 0.99 | 0.13–0.17 |
| whole test (both cases, wall clock) | about 7 s | 2.5–2.8 s |

The test's 3-node case now also checks `fsyncs * 2 < proposals`. On the
M3b build that check fails (0.99). The extra entries sent beyond one copy
per follower come from heartbeats: while a batch is in flight, a heartbeat
carries a batch from the same `next_index`.

Loops, 20 of 20 each ([run-records.md](../run-records.md)):
`raft_transport_test`, `batching_test`, `group_commit_test`,
`raft_node_cluster_test`, `read_after_failover_test`, `read_barrier_test`,
`deposed_leader_read_test`, `linearizability_cluster_test`,
`metadata_group_test`, `timer_reset_test` and `multi_shard_test`.

Other checks:

- `ctest`: 52 of 52, in the normal build and in an ASan+UBSan build.
- ThreadSanitizer: `scripts/run_tsan_tests.sh` reports nothing on any of
  its 17 tests.
- Mutations ([mutations.md](../mutations.md)): `batch-cap-off-by-one` (a
  batch one entry over `max_batch_entries`) and `propose-ignores-in-flight`
  (`propose()` sends to a peer that already has a request outstanding)
  are each killed 3 of 3 by `batching_test`.

## M3d. Persistent client connections

### The problem

- `LineClient` opened one TCP connection per request. Every request paid
  for a handshake and left a socket behind. Phase 3 changed the close to
  RST to stop TIME_WAIT piling up ([phase3/line-client-linger.md](../phase3/line-client-linger.md)),
  but it was still one new connection per request.
- `ClientServer` served each connection on one of 4 pool threads for the
  connection's whole life. So a client that kept a connection open held a
  thread, and 4 such clients stopped the node from answering anyone. That
  was STATUS limitation #5, known only from reading the code. Persistent
  connections would have triggered it in normal use, so the server had to
  change first.

### What changed

- **Server** (`ClientServer`): each connection gets its own thread, as
  inbound Raft connections already do (Bug G). At most
  `max_connections` are served (default 512, `SetMaxConnections`). A
  connection accepted beyond that gets `ERROR busy` and is closed. Threads
  of finished connections are joined on the next accept. `Stop()` shuts
  every open connection down and joins its thread. The 4-thread pool and
  the bench-only `KV_CLIENT_SERVER_THREADS` knob are gone; the
  constructor's `thread_pool_size` argument is kept, unused, so callers
  compile unchanged.
- **Client** (`net::LineConnection`): a kept-open connection to one
  address. It dials on first use and after any failure. If a reused
  connection fails before any byte of the reply arrives (the server closed
  it while it was idle, or restarted), it dials once more and sends the
  line again. That is safe here: GET, LEADER and STATS only read, and a
  write carries `(client_id, seq)`, so a second copy is dropped at apply
  time. A failure on a fresh connection, or after part of a reply, is
  returned as a failure, as before. After a timeout the connection is
  closed, so a late reply can never be read as the answer to the next
  request.
- `RaftGroupClient` keeps one `LineConnection` per node address. Its mutex
  already allows one operation at a time per client, so a connection is
  never shared by two requests. `RaftGroupClientOptions::persistent_connections`
  (default true) turns this off. `LineClient::RoundTrip` is unchanged.
- `kv_bench`: `KV_BENCH_ONE_SHOT=1` turns persistent connections off, so
  the M3d effect can be measured on its own. In `scripts/m2_experiments.sh`
  the `oneshot` cells replace the `pool64` cells, which no longer mean
  anything.

### Tests

- `client_server_idle_test` (new):
  - 8 clients connect and send nothing; a PUT from a 9th must be answered
    within 1 s. Built against b395f5b (before M3d), the 9th client got no
    reply within 1 s in 3 of 3 runs. After M3d it is answered at once.
  - one connection carries 100 PUT/GET pairs
  - above `max_connections` a new connection gets `ERROR busy`, and a
    closed connection frees its slot
  - `Stop()` with 8 idle connections open returns at once
  - 2,000 writes through `RaftGroupClient` against the real server: the
    node accepts 1 connection with persistent connections and 2,000
    without (its `client_connections` counter)
- `test_line_client`: `LineConnection` reuses one connection for 200
  requests; redials once when the server has closed an idle connection;
  does not retry a fresh connection that fails.
- `test_raft_group_client`: 50 writes use one connection; with
  `persistent_connections = false`, one connection per write.
- The test fake `FakeLineServer` answered only the first line on each
  connection and ignored the rest, which assumed one connection per
  request. `test_raft_group_client`, `test_metadata_client` and
  `test_client_router` failed with persistent connections for that reason
  alone. The fake now answers every line, as `ClientServer` does. No
  check in those tests was changed.

Checks: `ctest` 53 of 53, in the normal build and with ASan+UBSan.
ThreadSanitizer: no reports on any of the 18 tests in
`scripts/tsan_tests.txt` (`client_server_idle_test` added). Loops, 20 of
20 each ([run-records.md](../run-records.md)): `client_server_idle_test`,
`client_server_test`, `test_line_client`, `test_raft_group_client`,
`test_metadata_client`, `shard_node_test`, `metadata_group_test`,
`multi_shard_test`.
- Mutation `line-connection-no-redial` (a reused connection that died is
  not redialed) is killed 3 of 3 by `test_line_client`
  ([mutations.md](../mutations.md)). Its first run hung instead of failing:
  the test's echo server waited for a connection the mutated client never
  made. The server now gives up after 3 s.

## M3 evidence: the M2 cells, before and after

The M2 benchmark cells were run again after M3d with
`scripts/m2_experiments.sh 3 10`: 3 runs per cell, the same machine, a
Release build. The tables are generated:

- [m3/m3-vs-m2.md](m3/m3-vs-m2.md), from `scripts/m2_compare.py`. Each
  cell at a89eaad (the M2 run, before M3b, M3c and M3d) next to the same
  cell at c922398 (after all three).
- [m3/m3-results.md](m3/m3-results.md), from `scripts/m2_table.py`. Every
  cell of the new run, including the `oneshot` cells (a new client
  connection per request), which the M2 run did not have.

Read from those tables (medians of 3 runs):

- **Rejected AppendEntries per write: 0.00 in every cell.** Before, it was
  1.0–1.8 for raft3 and 0.4–0.8 for sharded. Entries per AppendEntries rose
  from 1.00 to 3.5–13.9, and AppendEntries per write fell from 4.0–6.3 to
  0.15–1.8.
- **fsyncs per write**, all replicas together: 2.75–3.01 before,
  0.95–1.90 after.
- **Throughput with fsync on**: 1.50× to 3.80× (raft3 r0 t8 1.61×, raft3
  r0 t32 1.95×, raft3 r50 t32 2.88×, sharded r0 t32 3.80×, sharded r50 t32
  1.50×). p99 fell in every cell, for example sharded r0 t32 from 41.5 ms
  to 5.8 ms.
- **Persistent connections on their own** (default cell against its
  `oneshot` cell, both after M3): 1.2–1.5× the throughput, and p99 3.2 to
  5.2 times lower in 3 of 4 cells (raft3 r50 t32: 32.4 ms → 6.7 ms).
- **fsync now shows**: with replication no longer the limit, the
  `nofsync` cells are faster than the default cells (raft3 r0 t32 16,650
  vs 11,140 ops/s). In M2 there was no measurable difference. That is
  expected: disk cost only shows once nothing slower hides it.
- **Sharding still barely scales on one machine.** Sharded against raft3
  at t32: 1.5× at r0 (16,876 vs 11,140), 1.0× at r50 (13,926 vs 13,867).
  Here 3 shards of 3 replicas are 9 server processes on 8 cores, with the
  client on the same cores. M11 measures this with separate machines or
  netem.
- **Variance is still large**: the fastest run of a cell is up to 1.6× its
  median (raft3 r0 t32: 10,971–18,217). These are medians of 3 runs on a
  laptop, not tight numbers.

## M3 evidence: the full benchmark matrix

`scripts/run_bench.sh 5 10 8` was rerun after M3: 145 runs, 5 per cell, the
same matrix as Phase 4. [benchmarks.md](../benchmarks.md) and
`docs/benchmarks.csv` are regenerated from it. Phase 4's CSV (abf8b72) is
kept as [m3/benchmarks-phase4.csv](m3/benchmarks-phase4.csv), and
`scripts/bench_compare.py` puts the two side by side, cell by cell:
[m3/benchmarks-vs-phase4.md](m3/benchmarks-vs-phase4.md).

About the commit: the rows say `0df000c+dirty`, because `kv_bench` reads
the work tree's state while it runs, and M4 edits started after the
campaign had begun. The binaries were built at its start, before the first
M4 file existed, so every run measured 0df000c.

Medians of 5 runs, Phase 4 → now:

- **Every networked replicated cell (raft3, raft5, sharded: 21 cells) is
  faster**: 1.46× to 3.28×. `inproc-readindex` (three nodes in one
  process, no client network) is 0.88×, inside this run's noise (below).
  - Write-heavy cells gain the most: raft3 r0 2.07× and 2.82× (uniform,
    zipf); raft5 r0 2.74× and 3.21×; sharded r0 2.65× and 2.58×.
  - Reads gain too: raft3 r100 1.57×, sharded r100 2.13×. Persistent
    connections help them, and so does ReadIndex no longer waiting behind
    rejected AppendEntries.
  - p99 fell in 15 of those 21 cells. It rose in 6 raft3/raft5 cells with
    reads (r100 and r50, 8 threads), by 0.08 to 0.72 ms. At r0 it fell in
    every cell, for example raft5 r0 zipf from 9.5 ms to 3.3 ms.
- **This run was slower and noisier than Phase 4's, so the gains are not
  exact.** The cells that M3 does not touch got slower:
  - `engine`: 0.60× to 0.91× (no Raft, no network).
  - `inproc-local`: 0.78×, and `inproc-readindex` 0.88×.
  - Their ranges are wide and reach Phase 4's numbers (engine r0 zipf:
    74,097–156,939 vs Phase 4's median 156,829).
  - The machine-drift table in benchmarks.md shows whole rounds at 0.83×
    and 1.22× of the cell means, with single runs as low as 0.56×.
  - So the machine, not the code, differed between the two campaigns.
    That would make the Raft gains above understated rather than
    overstated, but this data cannot show by how much.
- **fsync off vs on** (raft3 r0): 15,274 vs 9,244 ops/s, but the ranges
  overlap, so benchmarks.md calls it within noise. The M2 cells show the
  same direction.
- **Sharding on one machine**: at 32 threads, sharded vs raft3 is 13,427 vs
  12,716 ops/s, and the ranges overlap. As in M2, three shards are not
  shown to be faster than one group on one 8-core machine. This is still
  STATUS limitation #6, for M11.

## Follow-up found in M4: entries sent more than once

With M4's slower syncs, `group_commit_test`'s 3-node leader sent about
28,900 entries for 1,600 proposals under `F_FULLFSYNC`. That is 9 times the
3,200 the two followers need. With plain fsync it sent 4,700–18,700 over 20
runs, up to 5.8 times what they need. Followers skip the entries they
already have, so the waste is network and decoding, not follower syncs.

Leader fsyncs per proposal, 20 runs with plain fsync: 16 runs between
0.14 and 0.19, and 4 runs between 0.29 and 0.38, which were also the runs
with the most resent entries. Under `F_FULLFSYNC` the ratio was 0.50–0.52
and the test's `fsyncs * 2 < proposals` check failed 6 of 20 runs.
`group_commit_test` now pins plain fsync (`KV_FSYNC_MODE=plain`, next to
its 2 ms delay knob), so it measures the group-commit logic and not the
drive. After that it passed 20 of 20.

There were two causes, both from M3c.

1. **Heartbeats.** A heartbeat to a peer with a request in flight carried a
   batch from `next_index`, which is the batch already in flight. When
   follower syncs are slow, most heartbeats fall inside that window.
2. **Acks of earlier requests.** Right after an election, before every
   peer has answered once, `propose()` broadcasts each entry on its own.
   Those requests are in flight alongside the first batch. An ack that
   advanced `match_index` but stopped short of the end of the batch in
   flight was taken as the answer to that batch, so the leader sent a new
   batch from `match_index + 1`, overlapping the one in flight. From then
   on two requests were always in flight. Each older ack started another
   overlapping batch, and the pipeline never fell back to one request.
   This is what split the runs in two. Temporary counters showed that
   heartbeats sent none of the extra entries in a bad run once cause 1 was
   fixed; every extra entry came from this path.

The fix:

- `RaftNode::BuildHeartbeatFor`: a heartbeat to a peer with a request in
  flight carries no entries (`prev_log_index` = its `match_index`). If
  that peer's `match_index` has not moved for two heartbeat intervals, the
  heartbeat resends the batch, which keeps the recovery from lost messages.
- `RaftState::in_flight_end`: the last index of the request in flight to
  each peer. An ack that advances `match_index` but stays below it still
  counts toward commit, but the leader does not send the next batch.
  Failures still back off and resend at once.

`group_commit_test` (3 nodes, 1,600 proposals, 3 runs per variant):

| variant | fsync | entries sent | leader fsyncs per proposal |
|---|---|---|---|
| neither (282e61b) | `F_FULLFSYNC` | 22,244–26,207 | 0.41–0.47 |
| heartbeat change only | `F_FULLFSYNC` | 3,200–8,684 | 0.18–0.28 |
| `in_flight_end` only | `F_FULLFSYNC` | 4,875–5,010 | 0.18–0.19 |
| both | `F_FULLFSYNC` | 3,200–3,212 (5 runs) | 0.18–0.19 |
| heartbeat change only | plain, 2 ms delay | 4,704–9,327 in 4 of 8 runs, else 3,200 | 0.12–0.13, or 0.20–0.27 in the runs over 3,200 |
| `in_flight_end` only | plain, 2 ms delay | 3,519–3,606 (6 runs) | 0.12–0.14 |
| both | plain, 2 ms delay | 3,200–3,208 (10 runs) | 0.12–0.14 |

The test now checks that the leader sends fewer than 1.5 times the
entries its followers need. With the `in_flight_end` check removed (mutation
`partial-ack-resends`), that check failed in 2 of 8 runs.
`batching_test`'s `test_partial_ack_does_not_resend_the_batch_in_flight`
catches the same mutation in every run.
