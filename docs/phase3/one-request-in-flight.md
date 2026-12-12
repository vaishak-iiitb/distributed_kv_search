# One request in flight per client_id (flag #1, Step 5)

## The rule

Duplicate writes are dropped at apply time. An entry is skipped if its
`sequence_num` is not greater than the last one applied for its `client_id`
(`PersistentRaftNode::ApplyCommitted`). That is correct only if a client
never has two requests in flight. Otherwise seq 6 can reach the log before
seq 5. Seq 5 is then skipped as a "duplicate", but it still commits, so the
client is told `OK` for a write that never took effect.

`RaftGroupClient` keeps to the rule by holding its mutex for the whole of
`Put`, `Delete`, `PutIfNewer` and `Get`, retries included. Threads may share
one client. Their requests run one at a time, and a retry reuses its
sequence number.

## Evidence (`metadata_group_test`, real 3-node group)

* `test_threads_sharing_one_client_lose_no_writes`: 8 threads x 40 Puts
  through ONE `RaftGroupClient`. All are acknowledged, and all 320 read back.
* `test_one_client_id_with_concurrent_requests_can_lose_writes`: the same
  workload sent as raw `PUT 4242 <seq> ...` lines, with sequence numbers
  taken in order from one shared counter and 8 requests in flight at once.
  This is what the client would do without its mutex. The test prints how
  many acknowledged writes are missing and does not CHECK the count,
  because it depends on scheduling. Observed: 18, 47 and 23 of 320 in the
  three pre-fix runs of 12:24 (that code path is unchanged by Step 5), and
  27 of 320 after.

## What is not covered

* Two **processes** that are configured with the same `client_id`
  (`RaftGroupClientOptions::client_id`) break the rule, and nothing detects
  it. Ids are random 64-bit values unless pinned.
* `last_applied_seq_` is not persisted. After a restart, the replay of the
  whole log rebuilds it, so the dedup state matches the log again.
