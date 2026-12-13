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

This is the likely cause, not a proven one: the failing run left no record
of which socket held the port, and the failure is intermittent (Phase 4's
Linux Docker run passed 47 / 47 with the default range). What supports it:
the failure is at bind, and the test's ports (38000-38052) fall in the Linux
range. The check is repeated CI runs with the range set; see the table below.

The same applies to anyone running the tests on a Linux machine: set the
range first, or expect an occasional bind failure.

## Runs after the port-range change

| Run | Commit | Result |
| --- | --- | --- |
