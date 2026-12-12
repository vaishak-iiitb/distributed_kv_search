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

## What a "linearizable" verdict means

Only that THIS history has a legal order. It does not show that every
history would. It covers single-key GET/PUT/DELETE through
`RaftGroupClient`. It says nothing about multi-key atomicity, which the
system does not offer, or about the sharding layer.
