# Read consistency: leader changes (flag #2), deposed leaders (flag B) and related bugs (D, E)

## Summary

| | Status |
| --- | --- |
| A. A NEW leader served reads before applying entries it had already acknowledged | **Found by `multi_shard_test`, reproduced, fixed** (leader no-op + read barrier) |
| B. A DEPOSED leader that has not noticed it was replaced can still answer reads from stale state | **Fixed with ReadIndex** (Step 3). See section B |
| C. Followers answer a raw `GET` from local state | **Closed by the fix for E**: a non-leader now answers `NOT_LEADER [host:port]` |
| D. `match_index` inflation can let the leader commit an entry no follower has | **Fixed** (the acknowledgement now carries `match_index`). Proven at the state-machine level; never seen in a live cluster. See section D |
| E. A leader that steps down while a `GET` waits answered the `GET` from its local state | **Found while mutation-testing the barrier, reproduced deterministically, fixed.** See section E |

## A. The bug that was found

`multi_shard_test`'s write-then-kill phase failed in 11 of 11 real runs:
a `Put` was acknowledged, the shard leader was SIGKILLed immediately, and
`Get` on the new leader returned `NOT_FOUND`.

Why: a `Put` is acknowledged once a majority has the entry and the leader
advances its commit index. Followers only learn the new commit index from the
leader's NEXT `AppendEntries`, up to one heartbeat (50 ms) later. If the
leader dies in that gap, the new leader has the entry in its log but its
commit index (and therefore its applied key-value state) is behind. In Raft a
leader can only advance its commit index by committing an entry of its OWN
term, so with no new client write it stays behind indefinitely (design doc
section 2.6). `ClientServer` served `GET` straight from the local KV engine.

Evidence it was "not applied" rather than "lost": after the failure, one more
successful write made `Get` find the old key.

## The fix (A)

1. **Leader no-op.** When a node becomes leader, `RaftNode` appends a no-op
   entry of the new term (`kNoopCommand`, `"NOOP"`, deliberately not a valid
   encoded `Command`; `PersistentRaftNode::ApplyCommitted` skips it). When it
   commits, every earlier entry is committed and applied.
2. **Read barrier.** `RaftNode::GetFromLeader` waits (up to the propose
   timeout) until the no-op is committed and applied, then reads. It returns
   `kNotLeader` if the node is not the leader, `kNotReady` if the barrier does
   not clear in time.
3. **`ClientServer` GET.** A leader answers via `GetFromLeader`(`TIMEOUT` if not ready). A non-leader keeps the old local read.
4. **`RaftGroupClient::Get`** treats `TIMEOUT` and `NOT_LEADER` replies to a
   `GET` as retryable (re-probe), like the write path.

The pure state machine (`state_machine.cpp`) is unchanged, so its unit tests
are unaffected. The no-op is added one layer up, in `RaftNode`.

Cost: one extra log entry per leader election; reads on a brand-new leader
wait about one or two heartbeats for the no-op to commit.

## What A does NOT guarantee (B, C)

* **B, deposed leader.** A leader that was partitioned away and has not heard
  a higher term still believes it is the leader and, its barrier long since
  passed, answers reads from its own (possibly stale) state. Fixed by
  ReadIndex, see section B below.
* **C, follower reads.** A raw `GET` to a follower used to return its local
  state. Closed together with E (below): it turned out not to be harmless.

## B. ReadIndex: a deposed leader must not serve reads (fixed)

### The bug

The no-op barrier (A) makes a NEW leader wait until it has applied everything
committed before its term. It does nothing about an OLD leader. Partition the
leader L away from both followers. L hears nothing that would tell it a new
term began, so it stays in the leader role with its barrier passed. The
followers elect a new leader, a client writes `k = v2` through it, and the
write is acknowledged. A `GET k` that reaches L is answered from L's state
machine: `VALUE v1`, a value overwritten by an acknowledged write. A client
can reach L this way through a stale leader hint, or because L answered the
`LEADER` probe a moment earlier.

### The fix

A leader serves a read only after proving it was still the only leader at
some moment AFTER the read arrived. The rule is in `src/raft/read_index.h`,
and `RaftNode::GetFromLeader` follows it:

1. Wait for the no-op barrier (A), exactly as before.
2. Record `read_index = commit_index`.
3. Get a majority, counting the leader itself, to answer an AppendEntries
   that was **sent after the read arrived**, with a reply in the leader's
   **current term**.
4. Wait until `last_applied >= read_index`, then read from the local state
   machine.

If the node stops being leader of that term at any point, the answer is
`kNotLeader`, which goes on the wire as `NOT_LEADER host:port`. If it cannot
finish in time, the answer is `kNotReady`, sent as `TIMEOUT`. Either way
`RaftGroupClient` retries, and nothing stale is returned.

**Why step 3 proves leadership.** A follower answers in term T only if its
own term is T when it answers. A follower that had voted in a later term
would answer with that later term, and the leader would step down. So a
majority answering in term T after the read arrived means a majority were
still in term T at that point. Electing a leader for a later term needs a
majority of votes in that term. Any two majorities share at least one node,
and terms never go back, so no later leader existed when the read arrived.
Every write acknowledged before the read arrived was therefore committed by
this leader, and `read_index` covers it.

**Telling which reply answers which request.** `match_index` cannot do this:
two heartbeats can produce the same value. So `AppendEntriesRequest` gains
`read_round`, a counter that only grows during the process's life, and the
follower echoes it in `AppendEntriesResponse.read_round` on success and on
failure alike. The counter is stamped when a request is SENT
(`RaftNode::SendTo`). A read that arrives while the counter is R waits for
round R + 1, and any reply echoing R + 1 or more answers a request sent after
the read arrived. The counter is never reset; on a new term only the
remembered acks are cleared, so a late reply from an old term can never
vouch for a new one.

**Batching.** Reads that arrive while a round is on the wire all wait for the
NEXT round, which is broadcast once: when the current round is confirmed, or
on the next heartbeat tick if its replies were lost. A burst of reads
therefore costs about two broadcasts, not one per read
(`read_index_test: test_reads_during_a_round_share_the_next_one`).

**Wire change.** Both AppendEntries messages grow by 8 bytes. The response is
now 30 bytes. Frames in the old layouts are rejected as corrupt rather than
misread (`rpc_test`); nodes of different versions cannot talk, as with D.

### What it costs

Every linearizable read now waits for one AppendEntries round trip to a
majority, besides the commit-index wait. Step 9's benchmarks measure this
against a plain local read.

### Tests

* `test/unit/raft/read_index_test.cpp`: every rule of `ReadRounds`, including
  "an ack of an older round cannot confirm a newer read", batching, the
  forced round, and a randomized comparison of `Confirmed()` against a
  brute-force majority count (cluster sizes 1 to 7, 50 seeds each).
* `test/integration/deposed_leader_read_test.cpp`: three real nodes in one
  process. Partition the leader (`RaftNode::SetBlockedPeers`), write `v2`
  through the new leader, then `GET` at the old leader must not return `v1`.
  The test also checks that a follower redirects (E) and that reads work
  after healing. Results before and after the fix are in
  [../run-records.md](../run-records.md).
* `test/unit/raft/rpc_test.cpp`: `read_round` round trips in both messages
  and takes part in `operator==`; exact byte positions; old layouts rejected;
  every prefix of a frame needs more bytes.
* Mutation records in [../mutations.md](../mutations.md).

### What this does not cover

* Followers never serve reads, so all read load goes to the leader. Serving
  reads from followers (by asking the leader for a read index) was not built.
* There are no leader leases. With leases a leader could skip the round trip
  while its lease lasts, but leases depend on bounded clock drift, which this
  project does not assume.

## D. `match_index` inflation (fixed)

### The bug

`on_append_entries_response` used to handle a successful reply with
`match = next; next += 1;`, assuming every request carried exactly the entry
at `next`. An empty heartbeat (`next == last_index + 1`) also gets a success
reply, so `match_index[peer]` became `last_index + 1`: one past the leader's
log. Normally harmless, because `maybe_advance_leader_commit` only commits
indexes whose entry has the current term, and an index beyond the log has
none. But once the leader appended an entry at exactly that index, a heartbeat
ack that was already in flight (sent before the entry existed) made the
inflated match count as a replica, and the leader committed an entry that was
on the leader alone. If it then died, an acknowledged write was lost.

The window in a live cluster is narrow (an ack in flight while a write
arrives, roughly RTT / heartbeat interval of writes). It was never observed
live; it was reproduced deterministically against the real `state_machine.cpp`.

### The fix

* **Wire format.** `AppendEntriesResponse` gains `u64 match_index` after
  `success`. The frame grows from 14 to 22 bytes. All nodes run the same
  binary in this project, so there is no mixed-version support; an old-layout
  response frame is rejected as corrupt, not misread (`rpc_test` checks this).
* **Follower.** On success it reports `prev_log_index + entries.size()`: the
  prefix this request VERIFIED. It is not the follower's own last index (the
  follower may hold extra, unverified entries) and an empty heartbeat reports
  `prev_log_index`, never one more. Failure replies carry 0.
* **Leader.** On success, `match = max(match, min(resp.match_index, last_index))`and `next = max(next, match + 1)`. The clamp is defensive (an honest
  follower cannot match past the leader's log). `max` means a late, duplicated
  or reordered ack can never move `match` backwards. A failure still
  decrements `next`, as before.
* **Unchanged on purpose.** The first reply from each peer still only
  initialises `next_index` / `match_index` and is otherwise discarded. This is
  conservative, not unsafe.
* `raft_transport.cpp`, `fake_cluster.*` and `raft_node.*` needed no change.

### Tests

* `test/unit/raft/stale_ack_commit_test.cpp` (rewritten, now registered with
  `add_test`). The acks are built the way a real follower builds them. The old
  version built `{term, success}`, which leaves `match_index` at 0 and so
  passed against the fix without modelling the bug at all. It also checks
  liveness: a genuine ack of the new entry must still commit it.
* `test/unit/raft/ack_match_index_test.cpp` (new): follower reports (including
  a follower holding a longer, unverified log), leader clamp / monotonic /
  `next` rules, and a seeded random-schedule property test over `FakeCluster`(3 and 5 nodes, 40 seeds each, writes and empty heartbeats interleaved,
  random delivery order). After every step: `match_index` never exceeds the
  leader's log, describes a prefix the follower really holds, and
  `commit_index` is held by a real majority of logs.
* `test/unit/raft/rpc_test.cpp`: round trips with the new field (including
  maximum values), exact frame layout, rejection of the old layout, every
  prefix of a response frame needs more bytes.
* `test/unit/raft/commit_test.cpp`: three hand-built acks now say what a
  follower would say (`match_index` 2, 3, 2).

### How this was verified, and what it does not show

Done on Linux (g++ 13) in a sandbox, not on the M1 Mac:

* Bug reproduced on the unmodified code: `stale_ack_commit_test` failed
  exactly 2 checks (`match_index[1] <= last_index`, and
  `commit_index < proposed.index`).
* 10 hand-made mutants, each of which must make some test fail: revert to
  `match = next`, drop the clamp, let `match` move backwards, let `next` move
  backwards, drop the field from `operator==`, from encode, from decode,
  follower reports its own last index, follower reports one too many, failure
  replies carry a nonzero value. 10 of 10 were killed. The pre-fix logic is
  killed both by `stale_ack_commit_test` and, independently, by the random
  property test (it fails on the first seeds).
* All Raft unit tests under AddressSanitizer + UBSan: no reports.
* Full `ctest` on the fixed build: 33 of 34 passed. The one failure,
  `read_after_failover_test`, failed at node startup (`Start()` returned
  false) before any replication ran; it also fails the same way on the
  unmodified code in the same sandbox, and passed 5 of 5 on the fixed build
  when run alone. The startup failure is unexplained and is treated as a
  sandbox artifact, not as evidence about the fix.
* ThreadSanitizer on the multi-threaded tests reported only two pre-existing
  races, both `listen_fd_` written in `Stop()` and read in `AcceptLoop()`:
  one in `ClientServer`, one in `RaftTransport`. Nothing in
  `state_machine.cpp`, `rpc.cpp` or `RaftNode`. They are not fixed here.

**Repeated on the M1 Mac (2026-12-12).** The whole fail -> fix -> pass
sequence was replayed in a worktree at the pre-fix commit `ea34619`, applying
the fix in three pieces (wire, follower, leader) and recording every test run.
The result is the same code as `f72d767`. See [bug-d-replay.md](bug-d-replay.md).
On the fixed code, `multi_shard_test` passed 20 / 20 on macOS and 20 / 20 on
Linux, and the full suite passed under ASan+UBSan
([../run-records.md](../run-records.md)).

What this does NOT show: that the race is gone in a live cluster (it was never
observed live, so there is no live failure to compare against), or anything
about recovery after a crash.

## E. A read that outlives its leader's leadership (fixed)

### The bug

`ClientServer` answered `GET` like this: ask `RaftNode::GetFromLeader`; if
the answer was "not leader", fall back to a plain local read. The fallback
was meant for raw `GET`s sent to a follower (C), on the theory that
`RaftGroupClient` only ever asks the leader. But "the node that answered
`LEADER`" and "the leader when the `GET` is served" are not the same thing:

1. A `GET` reaches the leader and waits for the read barrier, because the
   leader's no-op has not committed yet.
2. While it waits, the leader steps down: it sees a higher term.
3. `GetFromLeader` returns "not leader", and `ClientServer` answers from the
   local state machine, which does not yet contain entries that were already
   acknowledged to clients.

The same happens if the node steps down between a client's `LEADER` probe
and its `GET`. The client receives a definite, stale answer (`NOT_FOUND` or
an old value) and has no reason to retry.

### How it was found

While mutation-testing the barrier, `read_barrier_test` was built to create
the state in which only the barrier prevents a stale read (see that test's
header). With the barrier ON, it still got `NOT_FOUND` for an acknowledged
write. The direct `GetFromLeader` call correctly said "not ready", but the
GET over the wire was answered from local state after the node lost its
leadership mid-wait. The node lost it because follower B, whose log lacked
the entry, kept failing the log check, and this code resets a follower's
election timer only on a SUCCESSFUL AppendEntries (see the note below), so B
started an election.

### The fix

`ClientServer` never answers `GET` from local state. If `GetFromLeader` says
"not leader", the reply is `NOT_LEADER [host:port]`, the same redirect a
write gets. `RaftGroupClient` already follows it. Every read a client sees
is therefore served by a node that was leader, with the barrier passed,
when it answered.

### Tests

`test/integration/read_barrier_test.cpp`, two trials, deterministic:
step 5a checks the barrier through `GetFromLeader` directly (`kNotReady`),
and step 5b checks the wire (`TIMEOUT` or `NOT_LEADER`, never `NOT_FOUND`).
On the code before the fix it failed 3 / 3 runs (step 5b); after the fix see
[../run-records.md](../run-records.md) (`BUG=E-...` rows).

### A note on follower election timers (not changed)

Raft's Figure 2 says a follower restarts its election timer on any
AppendEntries from the current leader. This code restarts it only when the
AppendEntries SUCCEEDS (`RaftNode::ResetElectionTimerIfWarranted`). A
follower whose log is behind fails the log check until the leader has
backed `next_index` up, so if that takes longer than an election timeout
(for example because the follower's replies are being lost), the follower
starts an election and disrupts a working leader. It is a liveness issue,
not a safety one, and it is left as is (rule: no unrelated Raft changes).
Recorded in [../STATUS.md](../STATUS.md).

## How A was verified

On the Mac, the mutation records in [../mutations.md](../mutations.md) show
`read_after_failover_test` failing 20 / 20 with the flag #2 fix removed.
Originally done in a sandbox with the REAL `state_machine.cpp`, `persistent_node.cpp`,
`raft_node.cpp` and `client_server.cpp` and the real `RaftGroupClient`, but
stand-in `RaftTransport` (in-process queues), persistence, `KVEngine`,
`ThreadPool`, `rpc` and `command.cpp`:

* Baseline (your unmodified code): acknowledged write, leader killed at once,
  `Get` returned `NOT_FOUND` in 6 of 6 trials.
* After the fix: 12 of 12 trials returned the value. Also: 30 Put/Get/Delete
  round trips, follower raw `GET` unchanged (since changed by E), a quorum-less leader's `PUT`times out.
* `read_after_failover_test` (in the repo): fails 3 of 3 on the original code,
  passes on the fixed code.
* ThreadSanitizer: no reports in the new code. One pre-existing race in
  `ClientServer::Stop()` (`listen_fd_` written in `Stop()`, read in
  `AcceptLoop()`), unrelated to this change.

NOT verified by the sandbox: the real TCP transport, disk persistence, and
the real `multi_shard_test` run against the fixed binaries. See the run-record
table in `integration-testing.md`.
