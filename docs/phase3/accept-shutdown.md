# Stopping an accept loop without racing on listen_fd_ (Step 5)

## The race

`ClientServer` and `RaftTransport` each run an accept thread:

```cpp
// AcceptLoop (accept thread)              // Stop() (caller's thread)
accept(listen_fd_, ...);                   shutdown(listen_fd_); close(listen_fd_);
                                           listen_fd_ = -1;
```

Two threads touched the same `int` with no synchronization. TSan reported it
(`client_server.cpp:78`, `raft_transport.cpp:103`) in every test that stops
a server; that was the only TSan finding at the Step 0 baseline and in every
step since. The data race is also a real hazard. If the accept thread
reads the fd number after `close()`, the kernel may already have given that
number to a new socket in the same process. That is likely in tests that run
three nodes in one process. `accept()` would then run on someone else's
socket.

## The fix

`net::AcceptStopper` (`src/net/stoppable_accept.h`):

* `Start()` creates a pipe before it starts the accept thread.
* The accept thread waits in `poll()` on the listening socket and on the
  pipe's read end. It calls `accept()` only once the listening socket is
  readable.
* `Stop()` writes one byte to the pipe, joins the accept thread, and only
  then closes the pipe and the listening socket.

`listen_fd_` is now written before the accept thread exists and closed after
it has ended, so no two threads ever touch it at once.

Why a pipe and not just reordering to `shutdown(); join(); close()`: on
macOS, `shutdown()` of a listening socket fails (returns -1) and does not
wake a thread blocked in `accept()`. Only `close()` wakes it, and calling
`close()` under the accept thread is exactly the race.
`test/repro/accept_wakeup.cpp` shows this: "shutdown -> -1, accept woke
within 1 s: no" and "close: accept woke within 1 s: yes" (Darwin 25.6,
arm64). The old code only worked because of the racy `close()`.

The phase 1 `TcpServer` (`src/net/tcp_server.cpp`) has the same pattern
and is left unchanged; it is not used by the replicated system.

## Tests

* TSan, generated rows in run-records.md (`env TSAN=thread ./<test>`, run
  from the TSan build):
  * Before (12:43, the build of `b700be4`): `client_server_test`,
    `raft_transport_test`, `metadata_group_test` and `shard_node_test`
    each exit with an error. Their logs hold 2 to 5 TSan reports each, all at
    `client_server.cpp:78` and `raft_transport.cpp:103`.
  * After (12:45-12:46): those four, plus `raft_node_cluster_test`,
    `read_after_failover_test`, `read_barrier_test`,
    `deposed_leader_read_test`, `test_client_router`,
    `test_raft_group_client` and `test_wal_stdio`: 11 / 11 pass, with 0 TSan
    reports in their logs.
* `raft_transport_test`, `test_start_stop_cycles_are_prompt_and_reuse_the_port`
  (new): 100 Start/Stop cycles on one port. Every 10th cycle has a peer
  connecting just before Stop. Each Stop must return within 500 ms.
* 20-run loops after the fix: `raft_transport_test`, `client_server_test`,
  `raft_node_cluster_test`, `metadata_group_test`, `shard_node_test`,
  `multi_shard_test`.

An unexplained observation, recorded honestly. Right after building the
fix (in a separate worktree, while other test loops ran), `raft_transport_test`
failed 4 runs in a row, always in its FIRST test
(`test_basic_send_and_receive`: the message did not arrive within 2 s).
It then passed 10 / 10, 30 / 30 idle, 20 / 20 under 10 busy `yes` processes,
and in the 20-run loop above. The pre-fix binary also passed 30 / 30 and
20 / 20 under the same conditions. A debug build showed the connection
accepted and the frame decoded and delivered. I could not reproduce the
failure, so its cause is unknown.
