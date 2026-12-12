# Résumé material

Every number below is in a generated table in this repository. The source
is given in brackets; it is for you, not for the résumé. If a number changes
because the benchmarks or tests are rerun, update it here from the new table.

## One-line description

Distributed key-value store in C++17 (no third-party libraries): LSM storage
engine, Raft replication with linearizable reads, and consistent-hash
sharding across Raft groups. Verified with a linearizability checker, chaos
tests and mutation testing.

## Bullets (pick 3-4)

- Built a sharded key-value store in C++17 from scratch: an LSM engine
  (skiplist memtable, WAL, SSTables with bloom filters, compaction), Raft
  replication, and a Raft-replicated metadata service that publishes
  versioned shard maps atomically.
- Implemented linearizable reads with a leader no-op barrier and ReadIndex
  (no leases or clock assumptions). Measured the cost: 38.9k vs 425k reads/s
  against an unsafe local read on the same leader (about 11x)
  [docs/benchmarks.md].
- Wrote a linearizability checker (Wing & Gong search with memoization,
  ambiguous writes) and validated it on 400 random linearizable and 100+
  corrupted histories. Used it to judge chaos tests with partitions, packet
  loss, crash-restart, clock skew, SIGKILL and SIGSTOP: 10 of 10 runs of
  13-20k operations each were linearizable [docs/chaos.md,
  docs/chaos-results.md].
- Fixed 10 concurrency and consistency bugs, each with a test that fails
  before the fix and passes after it. Several were found by the chaos tests,
  benchmarks and sanitizers built for the project. Among them: a Raft
  commit-safety bug (match_index inflation), stale reads after failover, a
  transport deadlock that silenced every 5-node cluster, and a replication
  message storm. Fixing the storm cut commit p50 latency under 8 concurrent
  writers from 15-18 ms to 1.6 ms (about 10x the commits)
  [README §4, docs/phase3/append-storm.md].
- Used mutation testing (patches that remove each fix) to check that the
  tests really catch the bugs they claim to. This found a test that caught
  its bug in only 1 of 20 runs, and led to a deterministic replacement
  [docs/mutations.md].

## Numbers you may quote (with their conditions)

| Claim | Number | Conditions | Source |
| --- | --- | --- | --- |
| 3-node Raft writes | 4,302 ops/s, p50 1.65 ms | 1 M1 machine, loopback, 8 closed-loop clients, fsync on (macOS `fsync`) | benchmarks.md |
| 3-node Raft linearizable reads | 10,747 ops/s, p50 637 us | same | benchmarks.md |
| ReadIndex cost | 38,855 vs 424,954 reads/s (~11x) | in process, 3 nodes, no client TCP hop | benchmarks.md |
| Storm fix | p50 15-18 ms -> 1.6 ms, ~160 -> 5.8 AppendEntries per commit | `append_storm`, 3 in-process nodes, 8 writers | phase3/append-storm.md |
| Port exhaustion fix | 13,625 -> 0 failed requests out of 30,000 | `time_wait_burst`, one client, loopback, macOS | phase3/line-client-linger.md |
| Chaos | 10 / 10 linearizable, 13-20k ops and 38-43 faults per run | 5-node groups, 120 s per run, seeds 1-5 | chaos-results.md |
| Tests | 47 ctest tests; key concurrency tests 20 / 20 in a row | macOS | run-records.md, STATUS.md |

## Claims you must NOT make

- **"Production-ready"** or **"production-grade"**. There is no
  snapshotting, no membership changes, no security, and it was never run on
  more than one machine.
- **"Scales linearly with shards"** or any sharding speed-up beyond the
  measured one. On one 8-core machine, 3 shards gave 1.2x one group at 32
  client threads, and adding client threads did not raise throughput.
- **"Durable against power loss."** macOS `fsync` does not flush the drive
  cache, and the storage engine's WAL is not fsync'd at all.
- **"Proven correct"** or **"formally verified."** The checker validates the
  histories that were recorded. It is not a proof. The chaos tests also
  missed a deliberately removed ReadIndex that a targeted test catches.
- **Any throughput number without its conditions** (one machine, loopback,
  8 closed-loop clients). And never the storage engine's 500k ops/s as the
  database's throughput: it has no network, no replication, and no fsync.
- **"Handles network delays and reordering."** The chaos tests drop
  messages; they never delay or reorder them.
- **"Exactly-once" without the qualifier:** it holds per client, with one
  request in flight per client id.
- **"Fixed a bug in Raft."** The bugs were in this implementation, not in
  the Raft algorithm.
