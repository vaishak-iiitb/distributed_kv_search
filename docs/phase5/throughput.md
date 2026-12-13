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
| `fsyncs` | `TermVoteStore::Save`, `PersistedLogStore::Append` / `Rewrite`, after a successful fsync |
| `log_records_written`, `log_writes` | `PersistedLogStore::Append`, one record per call today (M3b makes one write carry many records) |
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
