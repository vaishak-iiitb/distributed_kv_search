# Bug G: a 5-node Raft group can go mute (transport thread-pool starvation)

Found by the chaos campaign (Step 7), not by any earlier test.

## Symptom

In `scripts/run_chaos.sh` seeds 1-5 × 120 s at commit 542e435:

- `node_kill` (5 real `kv_metadata_server` processes) exited 2 in four of
  five seeds: "group never accepted a write" after a 30 s warm-up.
- `network_partition` (5 in-process nodes) stayed "linearizable", but in two
  seeds *every* operation was ambiguous (160/160, 164/164). A history in
  which nothing succeeds is trivially linearizable, so those verdicts say
  nothing.

Rerunning `network_partition 3 30` alone reproduced it. After the faults had
healed, every node still answered `LEADER` with `NOT_LEADER`. `sample` showed
every node's driving thread starting elections over and over
(`TermVoteStore::Save`) and 16 threads blocked in
`RaftTransport::HandleInboundConnection` on `read()`. TIME_WAIT stayed near
2,000, so this was not the port exhaustion of
[live-map-refresh.md](live-map-refresh.md), and no leaked server held a port.

## Cause

`RaftTransport` had one `ThreadPool` (4 threads by default) for two kinds of
work:

1. Each accepted inbound connection ran `HandleInboundConnection`: a loop of
   blocking `read()`s that lasts as long as the connection.
2. Each `Send()` was a short task: connect if needed, then write one frame.

A node in a group of N keeps one inbound connection per peer, N-1 of them.
For N = 3 that is 2 of the 4 threads, and sends still have 2 threads. For
N = 5 it is 4 of 4. Once all four peers have dialled in, every pool thread is
parked in `read()`. Each `Send()` is queued behind them and never runs. The
node still receives everything but can no longer send anything: no votes, no
vote responses, no heartbeats. Inbound connections beyond the pool size (a
peer that re-dialled after a fault) are queued the same way and never read.

Whether a 5-node group made progress depended on timing. Sends that were
queued before the fourth peer connected went out. A crashed or killed peer
freed a thread. That is why some seeds passed and others showed no progress
at all, and why every 3-node test (raft_node_cluster, multi_shard,
metadata_group, ...) passed. Nothing in the test suite ran a 5-node group
before the chaos tests.

## Fix

Inbound connections no longer use the pool. Each accepted connection gets its
own thread, so the pool runs only `Send()` tasks and can't be starved by
readers. The accept thread owns the list of reader threads and joins the
finished ones each time it accepts, so reconnect churn does not pile up
unjoined threads. `Stop()` joins the accept thread, then `shutdown()`s every
inbound socket (as before) and joins every reader thread. After `Stop()`
returns, no reader can still be calling into the node.

Why not just a bigger pool: the number of inbound connections isn't bounded
by the peer count. A peer that re-dials after a write error opens a new
connection while the old reader may still be blocked, and any process can
connect to the port. Any fixed size can be filled. A thread per connection
lets a reader block without stopping anything else.

## Evidence

`raft_transport_test`, `test_sends_still_flow_after_every_peer_has_connected_in`:
a hub with 6 peers receives from all 6, then must reach each of them.
Before the fix the hub cannot even read the last two spokes (their readers
wait in the queue behind four blocked ones) and reaches 0 of 6.

`raft_node_cluster_test`, `test_five_node_cluster_keeps_committing`: five
`RaftNode`s, 40 writes, each allowed 3 s. Before the fix: 0 of 40 committed,
in each of 5 runs. After: 40 of 40 and every node applies the last one.

The "before" rows were run with only `src/raft/raft_transport.{h,cpp}`
reverted to 542e435; the tests were the same files as the "after" rows.

End to end, the run that exposed it, `network_partition 3 30`: before, 160
ops in 120 s, all ambiguous, and no leader even after healing; after, 5,736
ops, 0 ambiguous, linearizable (run by hand, not recorded with the script;
the campaign rerun in [../chaos-results.md](../chaos-results.md) is the
recorded evidence).

Sanitizers after the fix: TSan (Debug, `-O1`) reports 0 races on
`raft_transport_test`, `raft_node_cluster_test`, `client_server_test`,
`metadata_group_test`, `read_after_failover_test`; ASan+UBSan ctest 45 / 45.

## Same pattern, not fixed: ClientServer

`ClientServer` also runs each client connection as a task on a 4-thread
pool. It does not deadlock in this project because `LineClient` sends one
request per connection and closes it, so a task lasts one request (at most
the 2 s propose timeout). But four clients that open a connection and keep it
idle would stall that node's client port, and any request beyond four
concurrent ones waits in the queue. This caps a node's client concurrency at
4, which the Step 9 benchmarks have to state.

Rows below are appended by scripts/record_run.sh from real exit codes.

| date (UTC) | git commit | tree | command | runs | passed | failed | exit codes | seconds | machine |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2026-12-12 14:59 | 542e435 | uncommitted changes | `./raft_transport_test` | 5 | 0 | 5 | 1x5 | 73 | Darwin arm64 |
| 2026-12-12 15:00 | 542e435 | uncommitted changes | `./raft_transport_test` | 20 | 20 | 0 | 0x20 | 9 | Darwin arm64 |
| 2026-12-12 15:12 | 542e435 | uncommitted changes | `./raft_node_cluster_test` | 5 | 0 | 5 | 1x5 | 687 | Darwin arm64 |
| 2026-12-12 15:13 | 542e435 | uncommitted changes | `./raft_node_cluster_test` | 20 | 20 | 0 | 0x20 | 35 | Darwin arm64 |
