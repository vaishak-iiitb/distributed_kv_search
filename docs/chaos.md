# Chaos testing and linearizability checking (Steps 7 and 8)

## One-line commands

```bash
scripts/run_chaos.sh <seed> <duration_s>          # both chaos tests, one row each in chaos-results.md
scripts/run_chaos.sh 42 120 network_partition     # only one of them
build/linearizability_checker build/chaos-runs/<run>/history.txt   # re-check a saved history
```

Each run keeps `history.txt` (every client operation with its invocation
and completion times), `nemesis.log` (every fault, with its time and
duration) and `summary.txt` in `build/chaos-runs/<test>-<seed>-<time>/`.
The rows in [chaos-results.md](chaos-results.md) are appended by the
script.

## The two chaos tests

| | `network_partition` (in process) | `node_kill` (real processes) |
| --- | --- | --- |
| Group | 5 `RaftNode`s + `ClientServer`s in one process | 5 `kv_metadata_server` processes |
| Faults | 3/2 partitions, isolating the leader, one-way loss A->B, 25% random loss on every link, crash-restart (stop, rebuild from disk) | SIGKILL 1-2 nodes (a majority survives), SIGKILL 3 (no majority), SIGSTOP 1-2 nodes |
| Clock skew | each node's timers run at a fixed rate in [0.6, 1.6] (`RaftNodeConfig::clock_rate`) | none |
| Clients | 4 threads, 40 keys, 50% GET / 40% PUT (unique values) / 10% DELETE | same |

Faults come one at a time, are held for 0.5-3 s and are then undone, with
0.5-2 s of calm in between. After the last fault, every key is read once
more. Then the whole history goes to the checker.

How partitions are made without root: `RaftNode::SetDropFilter` drops
messages inside the process, on send and on receive. This is the
"transport-level drop filter" route from the handoff, not a proxy.

**Clock skew.** Raft's safety does not depend on clocks: terms are logical,
and ReadIndex confirms leadership with a message round, not a lease. Only
liveness depends on timers. System clocks cannot be skewed without root,
so `RaftNodeConfig::clock_rate` (test only) makes a node's election and
heartbeat timers run fast or slow. `clock_skew_test` shows that it works
(time to the first leader in a 3-node group: rate 4 about 90 ms, rate 1
about 330 ms, rate 0.25 about 1.3 s). `network_partition` gives every node a
different rate.

**What is NOT covered.**
* Message delay and reordering: messages are dropped, never delayed. TCP
  keeps each connection in order, and there is no delaying proxy. A
  SIGSTOPped process is the closest thing here: its peers see silence, and
  it then acts on stale information.
* Disk faults (torn writes, fsync lies, a full disk).
* Faults in the sharding layer (router, metadata refresh); the chaos tests
  use one Raft group.
* Determinism: the seed fixes the fault schedule and the clients' choices,
  not thread or process timing. A failure is reproduced from its saved
  history and fault log, not by re-running the seed.

## The checker (`test/chaos/linearizability.h`)

* **Model.** Every key is an independent register (P-compositionality),
  checked on its own.
* **Search.** Wing & Gong search with Lowe's memoization over
  (set of linearized ops, register value).
* **Ambiguous writes.** A timed-out or unanswered write may or may not
  have taken effect, at any time after it was invoked. An ambiguous PUT
  whose (unique) value no read ever returned is dropped up front: leaving
  it out is always allowed, and it explains no read.
* **Ambiguous reads.** These are dropped.
* **Timestamps.** Times are taken just before sending and just after the
  reply, so each recorded interval contains the real one. That can only
  make the checker more permissive, never wrongly strict.

Validated before use (`linearizability_test`, in ctest):
* Hand-built histories with known answers: a stale read after an
  acknowledged write, a lost write, a value seen and then unseen, writes
  observed in two orders, and an ambiguous write that takes effect late or
  never.
* 400 random histories that are linearizable by construction are all
  accepted.
* 100+ sequential histories with one read corrupted are all rejected.
* The search budget gives "unknown", never a false verdict.

Mutation tests of the checker itself (manual run, recorded here rather than
by script):
* Removing the real-time rule fails 14 checks before a 60 s alarm stops it.
* Making every read legal fails 10 checks.
* "Ambiguous writes must be linearized" fails nothing. That is an
  equivalent mutant: an op with no completion can always be placed last.

**It flags a broken server.** `linearizability_cluster_test` records the
deposed-leader scenario (old leader cut off; the new leader acknowledges
v2; a client reads at the old leader) and checks the history.
* With ReadIndex it is linearizable.
* With `test/mutations/readindex-off.patch` the old leader returns v1, and
  the checker rejects the history in 5 / 5 runs (mutations.md).

## What the campaigns found

The first campaign (seeds 1-5 × 120 s, commit 542e435, the first rows of
[chaos-results.md](chaos-results.md)) found a real bug, though not in the
form of a violation:

* `node_kill` exited 2 in 4 of 5 seeds. The 5-node group never accepted a
  write.
* `network_partition` said "linearizable" every time, but in two seeds every
  operation was ambiguous (160/160, 164/164).

The cause was **Bug G**: a node with 4 connected peers had all 4 transport
pool threads blocked reading, so it could not send anything. Every 5-node
group was affected, and no earlier test ran one
([phase3/transport-starvation.md](phase3/transport-starvation.md)). Building
the benchmark then found **Bug H**, an AppendEntries storm under concurrent
writes ([phase3/append-storm.md](phase3/append-storm.md)).

The second campaign (same seeds, commit 2d03112, after both fixes): all 10
runs linearizable. Each network_partition run made 15,387-19,877 operations
through 38-41 faults, with 0 ambiguous. Each node_kill run made
13,489-19,110 operations through 38-43 faults, with 0-68 ambiguous.

Why network_partition has no ambiguous operations: `RaftGroupClient`
retries a timed-out request at the next leader with the same (client_id,
sequence number), and the server's de-duplication makes the retry
exactly-once. An operation stays ambiguous only when the chaos client's
overall timeout (4 s) runs out. That takes a long majority loss, such as
`node_kill`'s `kill-majority` fault. The in-process faults are held for at
most 3 s, and leader elections here take a fraction of a second.

**A vacuous run is no longer a pass.** The first campaign's all-ambiguous
histories were accepted because a history in which nothing succeeds is
trivially linearizable. Both tests now report
`INCONCLUSIVE (too few definite operations)` and exit 3 when fewer than 100
operations, or fewer than a quarter of them, had a definite outcome
(`chaos::TooFewDefinite` in `history.h`).

Checked by hand, both ways (output lines copied from the programs):

```
guard on 542e435 (before Bug G): network_partition seed=3 duration=60s skew=1 faults=21 ops=104 ambiguous=104 -> INCONCLUSIVE (too few definite operations)   exit 3
guard on current code:           network_partition seed=3 duration=60s skew=1 faults=21 ops=10494 ambiguous=0 -> linearizable   exit 0
                                 node_kill seed=3 duration=60s faults=20 ops=10230 ambiguous=4 -> linearizable   exit 0
```

## How sensitive the chaos tests are (mutation results)

`test/mutations/readindex-off.patch` (a leader serves reads from local state,
with no ReadIndex round) was run against both chaos tests, 2 × 60 s each
([mutations.md](mutations.md)):

| mutant | `linearizability_cluster_test` | `network_partition` | `node_kill` |
| --- | --- | --- | --- |
| readindex-off | killed 5 / 5 | survived 2 / 2 | survived 2 / 2 |

The two chaos tests did NOT catch this mutant, at either commit. A stale read
from a deposed leader needs four things at once: a client still talking to
the old leader, during the short time before it steps down, about a key
another client has just changed through the new leader, and a read of that
key. Random faults and 40 keys rarely line that up. The targeted cluster
test builds exactly that situation and catches the mutant every time. So the
chaos tests are evidence against gross failures (lost or resurrected writes,
divergent logs, stuck groups), not proof that subtle read anomalies are
absent.

## What a "linearizable" verdict means

Only that THIS history has a legal order. It does not show that every
history would. It covers single-key GET/PUT/DELETE through
`RaftGroupClient`. It says nothing about multi-key atomicity, which the
system does not offer, or about the sharding layer.
