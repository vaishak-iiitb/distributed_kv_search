# Interview notes: ten stories from this project

Each story follows the same pattern: what was wrong, how it was found, the
root cause, the fix, the evidence, and the follow-up questions to expect.
Every number here is in a committed doc or generated table; the link is
given so it can be checked. Before an interview, re-read the linked doc. The
details are what make a story believable.

---

## 1. A Raft leader that could commit an entry no follower had (Bug D)

- **What.** The leader updated `match_index` with `match = next; next += 1`
  on every successful AppendEntries reply, assuming each request carried the
  entry at `next`. An empty heartbeat also gets a success reply, so match
  could become `last_index + 1`, one past the leader's own log. If the
  leader then appended an entry at exactly that index while an old heartbeat
  ack was still in flight, that ack counted as a replica. The leader could
  commit a write that existed only on itself, and lose it if it crashed.
- **Found.** By reading the code against Raft's Figure 2, not by a failing
  run. It was never observed in a live cluster; the window is an ack in
  flight while a write arrives.
- **Fix.** The response now carries `match_index`, the exact prefix the
  follower verified (`prev_log_index + entries.size()`). The leader clamps
  it to its own log and never moves it backwards.
- **Evidence.** Reproduced deterministically against the real
  `state_machine.cpp`. Replayed on the Mac from the pre-fix commit: fail,
  fix in 3 pieces, pass, ending identical to the original fix
  ([phase3/bug-d-replay.md](phase3/bug-d-replay.md)). A randomized property
  test over `FakeCluster` checks after every step that match never exceeds
  the log and that commit is on a real majority.
- **Follow-ups.** "Why is it safe to trust the follower's number?" (It is
  the follower's own claim about its log, verified by the log-matching
  check; the leader clamps it and never moves backwards.) "Why didn't Raft's
  current-term commit rule save you?" (It does, until the leader appends at
  that exact index.)

## 2. Reads after failover returned NOT_FOUND for acknowledged writes (flag #2)

- **What.** A PUT was acknowledged, the leader was SIGKILLed, and a GET on
  the new leader returned NOT_FOUND. `multi_shard_test` failed in 11 of 11
  real runs.
- **Cause.** Followers learn the commit index only from the leader's next
  AppendEntries. The new leader had the entry in its log but hadn't applied
  it. It can only advance its commit index by committing an entry of its own
  term, and no client write had come in to give it one.
- **Fix.** Raft's own answer (section 8 of the paper): a new leader appends
  a no-op of its term, and GETs wait until that no-op is committed and
  applied (the "read barrier").
- **Evidence.** `read_after_failover_test` fails 20 / 20 with the fix
  removed and passes 20 / 20 with it
  ([phase3/read-consistency.md](phase3/read-consistency.md) section A,
  [mutations.md](mutations.md)).
- **Lesson.** "Acknowledged" means committed on a majority, not applied
  everywhere. Reads have to account for the gap.

## 3. Mutation testing found a test that didn't test (and Bug E)

- **What.** Removing only the read barrier was caught by
  `read_after_failover_test` in just 1 of 20 runs. The test passed mostly
  by luck of timing.
- **What I did.** Wrote `read_barrier_test`, which uses a fault-injection
  drop filter added to `RaftNode` to build the exact state in which only the
  barrier prevents a stale read. Building it exposed **Bug E**: a GET that
  waited on the barrier while its leader stepped down was answered from
  local state, stale and definite. Non-leaders now always redirect.
- **Evidence.** `read_barrier_test` 0 / 3 before the Bug E fix, 20 / 20
  after (read-consistency.md section E).
- **Lesson.** A passing test proves little until you've seen it fail
  against a deliberately broken version of the code.

## 4. Deposed leaders and ReadIndex (flag B)

- **What.** A leader cut off by a partition still believes it is leader and
  serves reads from stale state while a new leader accepts writes.
- **Fix.** ReadIndex. A leader answers a read only after a majority replies,
  in its term, to an AppendEntries sent after the read arrived (a
  `read_round` counter is echoed on the wire), and after applying up to the
  commit index it saw when the read arrived. No leases, so no clock
  assumptions.
- **Evidence.** Before: the partitioned old leader returned the overwritten
  value in 3 / 3 in-process trials and 2 / 10 real-process runs. After:
  20 / 20 for both. The linearizability checker rejects the history with
  ReadIndex patched out, 5 / 5 (`linearizability_cluster_test`).
- **Follow-ups.** "Why not leases?" (They need bounded clock drift. ReadIndex
  costs a round trip but no timing assumption; the cost is measured in
  [benchmarks.md](benchmarks.md).) "What does `read_round` protect against?"
  (A reply to a heartbeat sent before the read arrived proves nothing about
  leadership after it.)

## 5. CAS was the wrong primitive for an atomic publish (flag #3)

- **What.** Two admins publishing shard maps concurrently could both
  "win", and a lower version could overwrite a higher one. In the
  concurrent-publish test, 0 / 3 passed before the fix, with 2-8 winners
  per round.
- **The interesting part.** Compare-and-swap looked like the fix, but this
  codebase replays the WHOLE Raft log on restart (`last_applied` isn't
  persisted). Replaying `[CAS(A->B), CAS(absent->A)]` onto a state that
  already ends in A gives a different result than the first run
  (`scripts/replay_model.py`). So the fix is a version max-register (PUTV),
  decided at apply time and correct under any replay, followed by a
  linearizable read-back.
- **Evidence.** 20 / 20 after. Mutations of the max-register and of the
  read-back are each caught by at least one test
  ([phase3/atomic-publish.md](phase3/atomic-publish.md), mutations.md).
- **Lesson.** The state machine's recovery model decides which operations
  are safe to put in the log.

## 6. A WAL that deadlocked against unrelated file I/O (Bug F)

- **What.** `metadata_group_test` hung for over 10 minutes.
- **Found.** `sample` on the hung process: one thread was stuck in
  `fflush(nullptr)` inside `Wal::Append`, holding the node mutex, waiting
  for a stdio lock. On macOS's libc, `fflush(nullptr)` locks every open
  `FILE`, and it deadlocked against `fopen`/`fclose` in Raft persistence on
  other threads. A 41-line standalone program (`test/repro/fflush_all_deadlock.cpp`) reproduces it.
- **Fix.** Delete the call. The WAL writes through an `fstream`, so the call
  flushed nothing of its own anyway.
- **Evidence.** `test_wal_stdio` (watchdog thread, exits on a 3 s stall):
  0 / 5 before, 20 / 20 after
  ([phase1/wal-fflush-deadlock.md](phase1/wal-fflush-deadlock.md)).
- **Lesson.** Global operations ("flush everything") reach into code you
  don't own. Also: the WAL never fsyncs. That is documented as a durability
  limit; the Raft log, which does fsync, covers it.

## 7. Port exhaustion posing as flakiness

- **What.** `multi_shard_test` failed intermittently during live map
  refresh. Later, a `git push` failed with "Can't assign requested
  address".
- **Found.** By sampling `netstat` during runs: 14,698 sockets in TIME_WAIT.
  The client opens one TCP connection per request and closes first, so each
  request parks a port for 30 s; macOS has 16,384 ephemeral ports.
- **Fix.** After a complete response, close with `SO_LINGER {1, 0}` (RST,
  no TIME_WAIT). This is safe because nothing is left to send or read, and
  on loopback the risk TIME_WAIT guards against (stray old segments) is
  negligible.
- **Evidence.** 30,000 round trips: old client 13,625 failures and 16,375
  TIME_WAIT sockets; new client 0 and 0 (`time_wait_burst`,
  [phase3/line-client-linger.md](phase3/line-client-linger.md)).
- **Follow-ups.** "Why not persistent connections?" (After a failover a
  persistent connection points at the wrong node, so it's a client redesign.
  This was the minimal safe change.)

## 8. Five-node clusters went silent (Bug G), found by chaos testing

- **What.** In the first chaos campaign the 5-process cluster never accepted
  a write in 4 of 5 seeds. The in-process test said "linearizable", but in
  two seeds every one of its operations had timed out.
- **Cause.** The Raft transport ran inbound connections (long blocking
  reads) and outbound sends on the same 4-thread pool. In a 5-node group
  each node has 4 peers, so 4 readers took all 4 threads and no send could
  ever run. Every earlier test used 3 nodes (2 readers), which is why
  nothing caught it.
- **Fix.** Each inbound connection gets its own thread (joined on stop and
  reaped on accept); the pool only sends.
- **Evidence.** `raft_transport_test` hub-with-6-peers test 0 / 5 to 20 / 20;
  a 5-node commit test 0 / 5 (0 of 40 writes) to 20 / 20; chaos rerun
  10 / 10 linearizable with 15-20k operations per run
  ([phase3/transport-starvation.md](phase3/transport-starvation.md),
  [chaos-results.md](chaos-results.md)).
- **Second lesson.** A history in which nothing succeeds is trivially
  linearizable. The chaos tests now report INCONCLUSIVE (exit 3) when too
  few operations have a definite outcome, which is checked against the old
  code.

## 9. An AppendEntries storm, found by benchmarking (Bug H)

- **What.** One client thread: about 5,400 writes/s. Eight threads: about
  120 writes/s, with a p50 of 58 ms. More load made it slower.
- **Found.** By elimination (fsync off, ordered sends: neither helped), then
  measurement. A drop filter that drops nothing counted ~160 AppendEntries
  per commit with 8 writers, where 2 would do.
- **Cause.** Every successful ack, including stale and duplicate ones, sent
  the next entry again whenever the follower wasn't caught up, which under
  continuous writes is almost always. Each response produced a request, and
  new writes kept adding messages, so the number of messages circulating
  grew without bound.
- **Fix.** One condition: only a failure or an ack that advanced
  `match_index` sends again. Match advances once per index, so sends are
  bounded by the log length.
- **Evidence.** 8 writers: 5.8 AppendEntries per commit, p50 1.6 ms, about
  10x the commits ([phase3/append-storm.md](phase3/append-storm.md)).
  `ack_resend_test` 0 / 3 to 20 / 20.
- **Honest remainder.** With concurrent writers, a third of acks are still
  rejections from reordered sends, and there's no batching. Both are
  documented as limits.

## 10. Testing the tester: a linearizability checker I could trust

- **What.** A Wing & Gong search with Lowe's memoization, per key, which
  handles ambiguous (timed-out) writes as "may have happened at any time
  after invocation, or never".
- **Validated.**
  - Hand-built histories with known answers.
  - 400 random histories that are linearizable by construction, all
    accepted.
  - 100+ histories with one read corrupted, all rejected.
  - Mutating the checker itself: removing the real-time rule fails 14 checks
    and making every read legal fails 10. One mutant was equivalent, and I
    explain why rather than hide it.
- **Honest limit.** The ReadIndex-off mutant survives both random chaos
  tests (2 / 2 each) but is caught 5 / 5 by the targeted cluster test.
  Random faults rarely produce the exact deposed-leader window, so the chaos
  tests are evidence against gross failures, not proof of absence
  ([chaos.md](chaos.md)).

---

## Things to be ready to say "no" to

- "Is it production-ready?" No. There is no snapshotting (the log grows
  forever and is replayed in full on restart), no membership changes, and
  no batching. The storage WAL doesn't fsync, and on macOS `fsync` doesn't
  reach stable storage (that takes `F_FULLFSYNC`).
- "Did you test on a real network?" No. Everything ran on one machine over
  loopback.
- "Does sharding support cross-shard transactions or resharding?" No.
  Single-key operations only, and the shard map can change only in ways
  that keep every key's owner.
