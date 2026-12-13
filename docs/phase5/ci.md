# Continuous integration (Phase 5, M0)

Workflows: [.github/workflows/ci.yml](../../.github/workflows/ci.yml) on
every push and pull request, and
[.github/workflows/nightly.yml](../../.github/workflows/nightly.yml) weekly
(Sunday 03:17 UTC) and on demand.

| Job | What it runs |
| --- | --- |
| `linux-gcc` | ubuntu-24.04, g++, RelWithDebInfo, full `ctest` |
| `linux-asan-ubsan` | clang, `-fsanitize=address,undefined -fno-sanitize-recover=all`, full `ctest` |
| `linux-tsan` | clang, `-fsanitize=thread`, the tests in [scripts/tsan_tests.txt](../../scripts/tsan_tests.txt) via `scripts/run_tsan_tests.sh`; fails on a non-zero exit or any TSan report |
| `macos` | `macos-latest` (arm64), Apple clang, full `ctest` |
| nightly `flake-loops` | `multi_shard_test` x20 and four concurrent integration tests x20 each |
| nightly `chaos` | `scripts/run_chaos.sh <seed> 120`, histories uploaded as an artifact |

`ctest` runs without `-j` because the tests listen on fixed ports. Each job
is its own VM, so jobs never share ports.

## Two things CI found on its first runs

**The `macos-14` runner label is no longer offered.** The first run's macOS
job was cancelled before it started ("The configuration
'macos-14-arm64-us-default' is not supported"). The job uses `macos-latest`.

**Fixed test ports inside Linux's ephemeral port range.** On the second run,
`linearizability_cluster_test` failed under TSan on Linux at
`RaftNode::Start()` / `ClientServer::Start()`, that is, at `bind()`. It had
passed on the first run with the same code. The tests listen on fixed ports
from 9090 up to about 46300. Linux gives outgoing connections local ports
from 32768-60999 by default, so a client socket opened a moment earlier can
already hold a port that a later test wants to listen on. `SO_REUSEADDR`
does not help when the port is held by a live socket. macOS's ephemeral range
is 49152-65535, above every test port, which is why this was never seen on
the Mac. The Linux jobs therefore set
`net.ipv4.ip_local_port_range="49152 65535"` before running tests.

**Reproduced** in a Linux container that matches the runner (Ubuntu 24.04,
2 CPUs, the default range 32768-60999). The `docker/dev.Dockerfile` image ran
each test 20 times. The servers now print errno when `Start()` fails, which
is what turned "Start() returned false" into a cause:

```
--- metadata_group_test run 15 failed:
RaftTransport: bind on port 36202 failed: Address already in use (errno 98)
... the same for runs 16, 17, 18 and 19 ...
metadata_group_test: 14/20
```

Five failures in a row on the same port fit the mechanism. Outgoing
connections (Raft transport, `LineClient`) are created without
`SO_REUSEADDR`. Once one of them has used local port 36202, its socket
stays in TIME_WAIT for 60 s. While it does, Linux refuses to `bind` a new
listener to that port, even one that sets `SO_REUSEADDR`. When the TIME_WAIT
expires, the test passes again.

The first ASan failure (`read_after_failover_test`) happened before errno
was printed. It is not explained: that run already had the range set.
Later runs print errno, so if it happens again it can be diagnosed.

**A second, unrelated failure:** a check-then-act race in a test helper.
The same container run's 20th attempt failed differently:

```
metadata_group_test.cpp:225: CHECK failed: first_leader.has_value()
```

The test called `WaitForLeader()`, which returned true, and then
`Leader()`, which found no leader. An election finished in between. That
is legal Raft behaviour on a slow machine. CI's `linux-gcc` job failed the
same way once, at line 207. The test now uses `WaitForLeaderId()`, which
returns the leader seen by the same check that found one. The property under
test (a client that tries a follower first still succeeds) is unchanged.

The same applies to anyone running the tests on a Linux machine: set the
range first, or expect an occasional bind failure.

## CI runs so far

Generated with `scripts/ci_runs.sh` (newest first). Runs 49083286479 and
49083865802 are the two failures explained above. 49082555007 is the TSan
bind failure. 49082291503 is the cancelled `macos-14` job.

| Run | Commit | Branch | Result | Jobs |
| --- | --- | --- | --- | --- |
| 49086602979 | df17be4 | phase5-ci | success | linux-tsan success, macos success, linux-gcc success, linux-asan-ubsan success |
| 49083865802 | 28a0811 | phase5-ci | failure | linux-tsan success, linux-gcc failure, macos success, linux-asan-ubsan success |
| 49083286479 | 11f41be | phase5-ci | failure | linux-tsan success, macos success, linux-asan-ubsan failure, linux-gcc success |
| 49082555007 | 0e667dd | phase5-ci | failure | linux-asan-ubsan success, linux-gcc success, macos success, linux-tsan failure |
| 49082291503 | a822c69 | phase5-ci | cancelled | linux-tsan success, macos cancelled, linux-gcc success, linux-asan-ubsan success |
