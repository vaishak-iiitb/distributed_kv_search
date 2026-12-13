# Why sharding didn't scale (Phase 5, M2)

Phase 4's benchmarks (known limitation #6): three Raft groups gave only
1.2x the throughput of one group at 32 client threads, on one 8-core
machine. M2 tried to find the bottleneck before changing anything.

**Answer in one paragraph.** The machine was not the limit. Servers used
about 2.5 of 8 cores, the client less than one, and turning fsync off
moved no cell beyond the noise. The limit was the replication protocol.

- Every write became its own one-entry AppendEntries, broadcast as soon as
  it was proposed.
- Those messages were reordered on the way out, so followers rejected about
  30% of all AppendEntries for a log mismatch: 1.0 to 1.8 rejections per
  write on a single group.
- Each rejection costs a round trip, and some waited for a heartbeat (50 ms).
  That shows up as 15-90 ms p99 latencies, and in a closed loop as lost
  throughput.
- More concurrency made it worse. A bigger client pool raised the
  rejections to exactly 2 per write, every write's broadcast rejected by
  both followers, and roughly halved throughput.

So M3 starts with ordering and batching the replication messages, not with
the disk.

## Hypotheses and what tested each

| # | Hypothesis | Test | Result |
| --- | --- | --- | --- |
| H1 | The 4-thread `ClientServer` pool queues requests | `KV_CLIENT_SERVER_THREADS=64` (bench-only knob) | **Refuted.** Worse in all 4 cells: raft3 r0 5,704 -> 1,917 ops/s, sharded r50 9,264 -> 5,707. The small pool was acting as admission control |
| H2 / H7 | fsync time / one SSD shared by all groups | `KV_UNSAFE_NO_FSYNC=1` | **Not supported.** No consistent effect: raft3 r50 4,814 -> 6,970, raft3 r0 5,704 -> 2,213 (one slow outlier run), sharded r50 9,264 -> 9,180. All inside the run-to-run ranges |
| H3 | The benchmark client is the bottleneck | CPU per process; client stacks | **Refuted.** kv_bench used 64-82% of one core, and its threads spent 94-95% of their time waiting on sockets for replies |
| H4 | Not enough CPU (12 servers + client on 8 cores) | `ps` CPU per process during a run | **Refuted.** Servers about 250% in total (2.5 cores), the client under 1 core, so about 3.3 of 8 cores were in use |
| H5 | One entry per AppendEntries, one fsync per entry per replica | STATS counters (M3a) | **Confirmed as the shape:** entries/append 1.00 and fsyncs/write about 3 (one per replica) in every cell |
| H6 | Concurrent sends are reordered, followers reject, the leader backs up | `append_entries_rejected` counter | **Confirmed.** raft3: 1.0-1.8 rejected AppendEntries per write (about 30% of all of them), exactly 2.00 with the 64-thread pool. Sharded groups see 0.4-0.8, since each group gets a third of the concurrency |

## Measurements

Generated table, from `scripts/m2_experiments.sh 3 10` at commit a89eaad.
The rows are in [m2/m2-20261213T084135.csv](m2/m2-20261213T084135.csv) and
the table is [m2/m2-results.md](m2/m2-results.md), made by
`scripts/m2_table.py`. Each cell is 3 runs, interleaved. Read the min-max
ranges before any median: on this machine runs of the same cell differed
by up to 4x (raft3 r50: 1,859 to 7,643 ops/s). Only effects that hold in
every cell, or that exceed the ranges, are claimed above.

| cell | runs | ops/s median (min-max) | p50 ms | p99 ms | fsyncs/write | AppendEntries/write | rejected/write | entries/append | errors |
|---|---|---|---|---|---|---|---|---|---|
| raft3 r0 t8 | 3 | 6,382 (4,079-7,138) | 1.21 | 3.52 | 2.75 | 5.28 | 1.57 | 1.00 | 0 |
| raft3 r0 t32 | 3 | 5,704 (4,239-6,454) | 5.37 | 14.35 | 2.86 | 5.62 | 1.77 | 1.00 | 0 |
| raft3 r0 t32 pool64 | 3 | 1,917 (1,744-2,518) | 13.14 | 53.88 | 2.94 | 5.96 | 2.00 | 1.00 | 0 |
| raft3 r0 t32 nofsync | 3 | 2,213 (1,697-6,459) | 8.41 | 67.45 | 2.89 | 5.61 | 1.74 | 1.00 | 0 |
| raft3 r50 t32 | 3 | 4,814 (1,859-7,643) | 6.07 | 25.48 | 2.94 | 6.29 | 1.00 | 1.00 | 0 |
| raft3 r50 t32 pool64 | 3 | 2,760 (1,799-3,648) | 10.01 | 91.78 | 3.02 | 7.67 | 2.00 | 1.00 | 0 |
| raft3 r50 t32 nofsync | 3 | 6,970 (3,647-8,418) | 3.78 | 23.63 | 2.96 | 6.28 | 1.01 | 1.00 | 0 |
| sharded r0 t32 | 3 | 4,436 (4,242-4,705) | 1.00 | 41.53 | 3.01 | 4.00 | 0.66 | 1.00 | 0 |
| sharded r0 t32 pool64 | 3 | 3,618 (2,709-4,017) | 0.88 | 51.28 | 3.00 | 3.95 | 0.75 | 1.00 | 0 |
| sharded r0 t32 nofsync | 3 | 5,233 (4,271-6,737) | 0.72 | 51.48 | 2.99 | 4.06 | 0.76 | 1.00 | 0 |
| sharded r50 t32 | 3 | 9,264 (8,058-9,411) | 1.84 | 19.38 | 3.00 | 5.35 | 0.36 | 1.00 | 0 |
| sharded r50 t32 pool64 | 3 | 5,707 (5,518-6,879) | 1.04 | 42.63 | 2.99 | 5.74 | 0.76 | 1.00 | 0 |
| sharded r50 t32 nofsync | 3 | 9,180 (5,339-10,283) | 2.08 | 28.41 | 2.98 | 5.45 | 0.49 | 1.00 | 0 |

How the counter columns are computed: kv_bench reads every write-path
node's STATS counters at the start and end of the measured window, sums
them over all replicas, and divides by the writes proposed (M3a,
[throughput.md](throughput.md)).

What the table does NOT settle: whether three groups beat one. At r50,
sharded is 1.9x raft3 (9,264 vs 4,814). At r0 it is 0.8x (4,436 vs
5,704). Both comparisons sit inside the noise. Phase 4's "1.2x" was one
such comparison. After M3 removes the rejections, this is worth
re-measuring.

## Profiles

`scripts/profile_bench.sh` runs one benchmark and, during it, records CPU
per process (`ps`), disk transfers (`iostat`) and 3 s of `sample` stacks
from every process. `scripts/fold_sample.py` folds the stacks into
categories and flame graphs. It uses no third-party code. `sample` records
every thread every millisecond whether it runs or waits, so a share is
thread time, not CPU time. Idle pool threads count as much as busy ones,
so the shares below are read by stack, not by total. A profiled run is
slower than an unprofiled one, so its throughput is not a result.

Sharded, r50, 32 threads (artifacts in [m2/](m2/)): CPU, disk, a category
table, and flame graphs for
[the shard servers](m2/flame-sharded-r50-32-shard-servers.svg) and
[the client](m2/flame-sharded-r50-32-client.svg). The same for raft3. Where
the shard servers' threads were, by the deepest project frame:

| share | waiting in | where |
| --- | --- | --- |
| 47.4% | condition variable | `ThreadPool::WorkerLoop`, idle pool workers (transport send pool and client pool) |
| 8.9% | `read` | `RaftTransport::HandleInboundConnection`, one reader per peer, waiting for messages |
| 6.9% + 6.8% | `poll` | the two accept loops |
| 6.8% | sleep | `RaftNode::DrivingLoop` 10 ms tick |
| 6.7% | condition variable | `ShardNode::RefreshLoop` |
| 2.8% | `read` | `ClientServer::HandleClient`, waiting for a request line |
| 1.4% | condition variable | `GetFromLeader`, ReadIndex wait |
| 1.2% | condition variable | `WaitForCommit` |
| 0.5% | `fsync` | `PersistedLogStore::AppendBatch` |

The servers were mostly idle. Threads doing request work (commit wait,
ReadIndex wait, fsync) were a few percent of thread time. A request that
waits in the client pool's queue for a free thread appears in no stack at
all, which is why H1 had to be tested directly. Disk transfers ran at
14,500-18,200 per second for sharded and 10,700-12,600 for raft3
(`iostat`).

## What M3 does with this

Ordered in [throughput.md](throughput.md):

1. **Stop the rejections at the source.**
   - Messages to one peer leave in the order they were queued (a per-peer
     queue in the transport).
   - Proposals queue their AppendEntries while still holding the node mutex,
     so queue order is log order.
2. **One AppendEntries in flight per follower.** Entries proposed meanwhile
   accumulate and go out as one batch when the ack comes back. A follower
   then appends and fsyncs a batch at a time, which is group commit on
   followers.
3. **Group commit on the leader (M3b)**, already written when M2 ran. Its
   measured effect is reported separately, since M2 says fsync is not the
   main cost.

### Outcome (after M3)

All three were done (M3b, M3c), plus persistent client connections (M3d).
The same cells, rerun at c922398: rejected AppendEntries per write 0.00
in every cell, throughput 1.5-3.8x with fsync on. Sharded against raft3
is still only 1.0-1.5x on this machine. Tables and details:
[throughput.md](throughput.md#m3-evidence-the-m2-cells-before-and-after).

## Limits of this diagnosis

- One machine, loopback network, 3 runs per cell, and large run-to-run
  variance. The phase 4 drift analysis saw the same.
- `sample` attaches to running processes and slows them down. The profiles
  locate waiting; they don't time it.
- H2 / H7 "not supported" means fsync was not the limit **while rejections
  dominated**. Once M3 removes them, fsync may become the limit. M3 measures
  that again.
