# LineClient closes with RST after a complete exchange

## Problem

`LineClient` opens one TCP connection per request and closes it first. The
side that closes first with a normal FIN keeps the socket in TIME_WAIT for
2×MSL, 30 s on macOS, and the ephemeral range is 16,384 ports
(49152-65535). So one client process can make about 16,000 requests per
30 s, about 540 per second, before `connect()` fails with
`EADDRNOTAVAIL`. LineClient reports that as "no response", the same as a
dead server.

It had already caused trouble three times:

- The `multi_shard_test` live-refresh flake
  ([live-map-refresh.md](live-map-refresh.md)), 14.7k TIME_WAIT sockets.
  It was worked around by pacing the test's writer.
- During the Bug G loops ([transport-starvation.md](transport-starvation.md))
  the machine reached 16,454 TIME_WAIT sockets, and an unrelated
  `git push` failed with "Can't assign requested address".
- The Step 9 benchmarks are closed-loop clients doing thousands of requests
  per second, which would hit the same limit within seconds.

## Change

After a complete response line, `RoundTrip` sets `SO_LINGER {on, 0}` and
then closes. The kernel sends RST instead of FIN and frees the port at once,
with no TIME_WAIT. This is safe here for three reasons:

- At that point nothing is left to send and nothing more is expected, so the
  RST can't discard data either side still needs.
- The server's `HandleClient` treats the reset like EOF (its `read()` fails
  and it closes).
- TIME_WAIT exists to keep stray segments of an old connection from being
  taken for a new one on the same 4-tuple. On loopback, with no delayed
  segments in flight after a completed exchange, that risk is negligible.

On a failed or partial exchange the normal close is kept. The protocol and
the server are unchanged.

Not done: persistent connections. They would save the handshake per request
too, but a persistent connection to the old leader has to be detected and
dropped after a failover, which is a client redesign.

## Evidence

`test_line_client` (registered in ctest):

- `test_complete_exchange_ends_with_reset_not_time_wait`: a test server reads
  once more after replying. It sees ECONNRESET (RST), not 0 (FIN).
- The two tests that check incomplete exchanges still fail properly.

Before the change the first test fails 3 / 3; after, 20 / 20 (rows below).

`time_wait_burst N port` (`test/repro/time_wait_burst.cpp`): N sequential
round trips against a local server, then counts TIME_WAIT sockets on that
port. Output lines copied from the program; "old" is the same program linked
against `line_client.cpp` from commit 93a09bd:

```
old: n=30000 ok=16375 failed=13625 seconds=5.58 time_wait=16375
new: n=30000 ok=30000 failed=0 seconds=1.82 time_wait=0
new: n=5000  ok=5000  failed=0 seconds=0.32 time_wait=0
```

The old client stops at 16,375 successes, the size of the ephemeral range.
Every later request fails at once.

The heaviest LineClient users ran 20 times each after the change
(`multi_shard_test`, `shard_node_test`, `deposed_leader_process_test`, rows
below), all passing. Right after those 60 runs the machine had 58 TIME_WAIT
sockets (`netstat -an | grep -c TIME_WAIT`). For comparison, during the Bug
G loops before the change (different tests: metadata_group, read_after_failover,
client_server) it reached 16,454. ctest 46 / 46.

Rows below are appended by scripts/record_run.sh from real exit codes.

| date (UTC) | git commit | tree | command | runs | passed | failed | exit codes | seconds | machine |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2026-12-12 15:21 | 93a09bd | uncommitted changes | `./test_line_client` | 3 | 0 | 3 | 1x3 | 0 | Darwin arm64 |
| 2026-12-12 15:21 | 93a09bd | uncommitted changes | `./test_line_client` | 20 | 20 | 0 | 0x20 | 0 | Darwin arm64 |
| 2026-12-12 16:55 | 93a09bd | uncommitted changes | `./multi_shard_test .` | 20 | 20 | 0 | 0x20 | 381 | Darwin arm64 |
| 2026-12-12 16:56 | 93a09bd | uncommitted changes | `./shard_node_test` | 20 | 20 | 0 | 0x20 | 52 | Darwin arm64 |
| 2026-12-12 16:56 | 93a09bd | uncommitted changes | `./deposed_leader_process_test` | 20 | 20 | 0 | 0x20 | 56 | Darwin arm64 |
