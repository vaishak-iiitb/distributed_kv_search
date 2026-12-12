# Bug H: stale acks kept resending entries (an AppendEntries storm)

Found while building the Step 9 benchmark, not by any correctness test.
Nothing here was ever incorrect; the bug was in how much work each write
cost, and that cost grew with load.

## Symptom

`kv_bench --config raft3 --workload r0` (3 `kv_metadata_server` processes,
100% PUT): one client thread got 5,354 writes/s at p50 180 us. Eight
threads got 120 writes/s at p50 58 ms, 45x slower with 8x the clients.
Turning fsync off did not help. Neither did a 1-thread transport send pool,
which keeps sends in order. `sample` showed the leader's client threads
almost always in `WaitForCommit` and the followers mostly idle: nothing was
CPU-bound, commits just arrived late.

`test/repro/append_storm.cpp` counts messages with the `RaftNode` drop
filter (a filter that drops nothing sees every message). With 3 in-process
nodes and 1 writer, the leader sent 13-121 AppendEntries per commit; with
8 writers, 159-165. A commit needs one AppendEntries to each of 2 followers.

## Cause

`on_append_entries_response` (state_machine.cpp), on a successful ack:

```cpp
if (next <= state.log.last_index()) {   // follower not caught up
    ... send the entry at next ...
}
```

This ran for every success ack, including stale ones (an ack for an index
the leader already knew was matched) and duplicates. Under continuous
writes the follower is almost never caught up, because the newest entry is
always in flight. So:

- Every AppendEntries produces exactly one response.
- Almost every response produced another AppendEntries, usually a duplicate
  of an entry already in flight.
- New messages kept entering: one per proposal per follower, plus one per
  heartbeat.

The number of messages circulating per follower therefore only grew while
writes continued. It shrank only when the follower briefly caught up. Every
send on a node goes through one transport lock
([transport-starvation.md](transport-starvation.md)), and every received
message takes the node mutex and is persisted. So the duplicates delayed the
messages that mattered, and more writers meant a faster storm.

## Fix

A success ack now causes a send only if it advanced `match_index`:

```cpp
const bool advanced = acked > match;   // computed before match is updated
...
if (next <= last_index && (!resp.success || advanced)) { ... }
```

- Match only moves forward, and only once per index, so all ack-driven sends
  together are bounded by the log length. They can no longer feed themselves.
- Catch-up is unchanged. A rejection still backs `next_index` off and
  retries, and each advancing ack still sends the following entry.
- A lost ack is still recovered by the next heartbeat (`BuildHeartbeatFor`
  carries the entry at `next_index`), as before.
- Safety does not depend on this code path. Which entries a follower holds,
  and when the leader may commit, are decided exactly as before; only the
  number of redundant messages changes.

This is a one-condition change to `state_machine.cpp` (the handoff asks to
touch that file minimally).

## Evidence

`ack_resend_test` (pure, in ctest): stale and duplicate success acks send
nothing (3 checks failed before), while an advancing ack still sends the next
entry and a failure still backs off and retries (passed before and after).

`append_storm <threads>` (3 in-process nodes, 3 s of writes), output lines
copied from the program, two runs each:

```
before  threads=1 commits=13796 p50=191us   p99=581us   append_entries=181506 per_commit=13.2  resp_fail=0
before  threads=1 commits=4732  p50=201us   p99=9650us  append_entries=575091 per_commit=121.5 resp_fail=4320
before  threads=8 commits=1205  p50=18240us p99=65987us append_entries=198281 per_commit=164.5 resp_fail=1107
before  threads=8 commits=1320  p50=14733us p99=52752us append_entries=209797 per_commit=158.9 resp_fail=267
after   threads=1 commits=19578 p50=137us   p99=362us   append_entries=54795  per_commit=2.8   resp_fail=0
after   threads=1 commits=21527 p50=133us   p99=271us   append_entries=60476  per_commit=2.8   resp_fail=0
after   threads=8 commits=13775 p50=1583us  p99=3861us  append_entries=80421  per_commit=5.8   resp_fail=26097
after   threads=8 commits=13633 p50=1682us  p99=3230us  append_entries=78806  per_commit=5.8   resp_fail=25310
```

With 8 writers: about 10x the commits, p50 down from 15-18 ms to about
1.6 ms, and 5.8 AppendEntries per commit instead of about 160. The "before"
numbers vary widely from run to run because the storm feeds on itself; the
"after" numbers are stable.

After the fix: ctest 47 / 47, and TSan reports 0 races on
raft_node_cluster, read_after_failover, metadata_group, read_barrier,
raft_transport and client_server.

## What is still slow, and why (not changed)

- With 8 writers, a third of the acks are rejections (`resp_fail` above).
  Proposals are sent after the node mutex is released, so two writers'
  AppendEntries can leave in either order, and the transport's send pool can
  reorder them again. A follower that receives entry n+1 before entry n
  rejects it, and the leader backs off and resends, costing one extra round
  trip. That is why 8 writers commit less per second than 1 (13.7k vs 20k
  in 3 s here).
- Each AppendEntries carries at most one entry (proposals, retries and
  heartbeats alike), so there is no batching. A follower that is far behind
  catches up one entry per round trip.

Both are throughput limits, not correctness problems. Fixing them means
sending in log order per peer and batching entries. That is a change to
replication's structure, out of scope here, and listed in STATUS.md as a
known limitation.

Rows below are appended by scripts/record_run.sh from real exit codes. One
row (`multi_shard_test .`, 127x20) was deleted: a shell quoting error passed
"./multi_shard_test ." as one word, so nothing ran. The rerun is the last row.

| date (UTC) | git commit | tree | command | runs | passed | failed | exit codes | seconds | machine |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2026-12-12 17:05 | d2cfc45 | uncommitted changes | `./ack_resend_test` | 3 | 0 | 3 | 1x3 | 0 | Darwin arm64 |
| 2026-12-12 17:06 | d2cfc45 | uncommitted changes | `./ack_resend_test` | 20 | 20 | 0 | 0x20 | 0 | Darwin arm64 |
| 2026-12-12 17:10 | d2cfc45 | uncommitted changes | `./read_after_failover_test` | 20 | 20 | 0 | 0x20 | 124 | Darwin arm64 |
| 2026-12-12 17:11 | d2cfc45 | uncommitted changes | `./raft_node_cluster_test` | 20 | 20 | 0 | 0x20 | 34 | Darwin arm64 |
| 2026-12-12 17:12 | d2cfc45 | uncommitted changes | `./metadata_group_test` | 20 | 20 | 0 | 0x20 | 33 | Darwin arm64 |
| 2026-12-12 17:14 | d2cfc45 | uncommitted changes | `./linearizability_cluster_test` | 20 | 20 | 0 | 0x20 | 175 | Darwin arm64 |
| 2026-12-12 17:21 | d2cfc45 | uncommitted changes | `./multi_shard_test .` | 20 | 20 | 0 | 0x20 | 390 | Darwin arm64 |
