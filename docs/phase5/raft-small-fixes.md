# Two small Raft fixes (Phase 5, M1)

Both were listed as known limitation #7 in [STATUS.md](../STATUS.md). Both
are liveness problems, not safety problems: nothing wrong was ever read or
committed. They are fixed now because Phase 5 builds on them. Membership
changes grow a group from one node, and a follower that deposes a healthy
leader makes every later fault test noisier.

## M1a. A single-node group never elected itself

**What was wrong.** On an election timeout a node becomes a candidate,
votes for itself and broadcasts RequestVote. It checked for a majority only
when a RequestVoteResponse arrived. With one node there is nobody to answer,
so the self-vote, which already is a majority of one, was never counted. The
same gap existed for commits. The leader's commit rule
(`maybe_advance_leader_commit`) ran only when an AppendEntriesResponse
arrived, so a lone leader could not have committed anything either.

**Repro.** [test/unit/raft/single_node_test.cpp](../../test/unit/raft/single_node_test.cpp)
drives the pure core (`handle`, `propose`) and then a real `RaftNode` with
no peers: 20 writes, a read, a restart, another read. Before the fix: 35
failed checks (no leader, so nothing committed and nothing could be read).

**Fix.** Three parts:

1. `state_machine.cpp`, `on_election_timeout`: after the self-vote, if it is
   already a majority, become leader at once. The candidate-to-leader step is
   now one helper, `become_leader`, used by both this path and the
   vote-counting path, so they cannot drift apart.
2. `state_machine.cpp`, `propose`: if the group has one node, run the commit
   rule right after appending. `propose()` takes no `cluster_size` and its
   signature is kept. `handle()` now records its `cluster_size` argument in
   `RaftState::known_cluster_size`, and `propose()` reads it there. With more
   than one node this does nothing: the leader's own copy is not a majority.
   The entry is applied only after it is persisted, because
   `PersistentRaftNode::Propose` persists before it applies `to_apply`.
3. `raft_node.cpp`, `DrivingLoop`: a single node now wins its election on
   the timeout path, not in `OnMessage`. So the steps a new leader takes
   (reset the ReadIndex acks, append the no-op that the read barrier waits
   for) were added there too. Without step 3 the test still failed: writes
   committed, but reads waited forever for a no-op that was never appended.

## M1b. A lagging follower could depose a healthy leader

**What was wrong.** Raft's Figure 2 says a follower becomes a candidate if
its election timeout passes "without receiving AppendEntries RPC from
current leader". `RaftNode::ResetElectionTimerIfWarranted` restarted the
timer only after a SUCCESSFUL AppendEntries. A follower whose log is far
behind fails the log check until the leader has walked `next_index` back far
enough. If that takes longer than an election timeout, the follower starts
an election. It cannot win, because its log is behind and the others refuse
to vote for it. But its higher term reaches the leader, which steps down.
The group then has to elect a leader again, and the cycle repeats for as
long as the follower is behind.

**Repro.** [test/integration/timer_reset_test.cpp](../../test/integration/timer_reset_test.cpp):

1. In a 3-node group, write 30 entries and wait until all three nodes hold
   them. The leader's `next_index` for follower C is now 31.
2. Stop C and delete its log and KV data, but keep its term file (a replaced
   disk). Restart it with an empty log.
3. Drop every failed AppendEntriesResponse C sends. The leader never learns
   it must back up, so every heartbeat C gets fails its log check. This
   stands in for a backup that takes longer than an election timeout (a long
   log over a slow link). The drop filter is what makes it deterministic.
4. Watch for 2 s, which is 10 or more election timeouts.

Before the fix, 3 of 3 runs failed the same way. The terms climbed from 3 to
25 or 27 in 2 s, and the leader lost its leadership:

```
leader term 3 -> 25, follower C term 3 -> 25, leader kept: no
leader term 3 -> 27, follower C term 3 -> 27, leader kept: no
leader term 3 -> 25, follower C term 3 -> 25, leader kept: no
```

After the fix, 3 of 3 runs passed:

```
leader term 1 -> 1, follower C term 1 -> 1, leader kept: yes
```

Then the filter is removed, the leader backs up normally, and C catches up.

**Fix.** In `ResetElectionTimerIfWarranted`, any AppendEntries whose term
equals the node's current term restarts the timer, provided the node is a
follower after handling it. A candidate that receives one from its term's
leader steps down to follower in `handle()`, so it counts too. A request
from an older term does not count, because its sender is no longer leader.
The pure core (`state_machine.cpp`) is unchanged for M1b.

## Evidence

- `ctest`: 49 / 49, the 47 earlier tests plus these two.
- Both new tests and the tests that touch the changed code were each run 20
  times. The rows are in [run-records.md](../run-records.md), appended by
  `scripts/record_run.sh`.
- ThreadSanitizer: see run-records.md and the CI `linux-tsan` job, which now
  also runs both new tests.
