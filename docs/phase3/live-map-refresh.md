# Live shard-map refresh (Step 4)

## What it does

Before this step, a shard node fetched the shard map once, at startup, and
enforced that version forever. Now `ShardNode` also runs a background thread
that fetches the map every `map_refresh_interval` (default 1 s; the
`kv_shard_server` flag is `--map-refresh-ms`, and 0 disables it). For each
newer map it decides whether it can switch to it safely
(`sharding::EvaluateMapUpdate`, a pure function).

| Candidate map | Decision | Why |
| --- | --- | --- |
| Version not newer than the one in force | ignore | Versions never go backwards, even if a lagging metadata read returns an old map. |
| Fails `Validate()` or does not decode | refuse | |
| This node's shard is missing, or its node list differs in size, order or any address | refuse | A node's position in the list is its Raft `NodeId`. Changing the list would be a Raft membership change, which this project does not implement. |
| `vnodes` or the set of shard ids differs | refuse | The ring is built from exactly these two inputs, so changing them moves keys between shards. There is no data migration, so the new owner would not have the data. |
| Anything else (a pure version bump, another shard's addresses) | accept | Every key keeps its owner (`test_map_update` checks 5,000 keys). |

On **accept**, the node builds a new ring and swaps the key guard in one step
(`ClientServer::SetKeyGuard` stores an immutable `shared_ptr`). Requests
already inside the old guard finish with it; new requests use the new one.
`WRONG_SHARD` replies now carry the new version.

On **refuse**, the node keeps serving the map in force and logs ONE line per
refused version, for example:

    ERROR shard 0 node 2: refusing map v3 moves keys between shards (vnodes 64 -> 128, 2 -> 2 shards); there is no data migration, so this would lose data; still serving map v2

## Why refusing is safe for clients

A router that picked up a refused map routes a moved key to its new owner,
which still enforces the old ring and answers `WRONG_SHARD <old version>`.
`ClientRouter` sees a node that is not ahead of its own map and returns an
error. It does not retry somewhere else and does not invent `NOT_FOUND`. So
the client gets a loud failure, never a wrong answer. `multi_shard_test`
phase 3 checks exactly this against all 200 keys.

## What this does NOT do

* **No data migration.** A map that moves keys can only be refused. Growing
  the cluster (more shards, more vnodes) needs a migration protocol, which is
  out of scope.
* **No membership changes.** Moving one replica of a shard to a new address
  needs Raft joint consensus (or single-server changes); refused.
* **No push.** Nodes poll. With the default 1 s interval a safe map reaches
  all nodes within about a second; until then nodes report the older version,
  which is harmless because the ownership of every key is identical.
* Publishing an unsafe map is not prevented at the metadata group yet.
  `kv_admin publish` should check it before writing; see Step 5 (flag #3).

## Tests

* `test/unit/sharding/test_map_update.cpp`: one test per row of the table,
  plus "accepted maps keep every key's owner" checked on 5,000 keys.
* `test/integration/shard_node_test.cpp`,
  `test_live_map_refresh_accepts_safe_maps_and_refuses_others`: a running
  node with a scripted metadata store follows v1 -> v2, refuses v3 (vnodes)
  and v4 (own address), reports each exactly once, accepts v5 (another
  shard's address) by comparing it with v2 rather than the refused maps,
  and ignores an older map that reappears.
* `test/integration/multi_shard_test.cpp`, phase 3, with real processes:
  a safe map is published while a writer runs. All 6 nodes switch, every
  acknowledged write reads back, and no write fails. Then an unsafe map is
  published: all 6 nodes refuse it with one ERROR line each, and a router
  using it gets errors for every moved key and correct values for the rest.

## A flake found on the way: ephemeral ports, not the refresh

The first version of phase 3 ran its writer in a tight loop. It failed 3 times
in about 27 runs, in two ways: `publish v2 failed: no response from
127.0.0.1:21011`, and a map-version probe of a shard node that got no reply.
The servers were healthy. Their logs showed nothing unusual, and an external
probe sending `LEADER` to every metadata node every 50 ms never saw a reply
slower than 79 ms.

The cause was the client. `LineClient` opens a new TCP connection for every
request (see `src/net/line_client.h` for why), and the client side of every
closed connection keeps its ephemeral port in TIME_WAIT for 2*MSL. On macOS
that is 30 s (`net.inet.tcp.msl` = 15000), and the port range is
49152-65535, which is 16,384 ports. A sampled run had **14,698 TIME_WAIT
sockets** with only 3.5k writes. The failing runs had 10-12k writes, and
each read-back `Get` uses two connections (the `LEADER` probe, then the
`GET`). They ran out of ports, `connect()` failed, and `LineClient` reports
that the same way as a server that did not answer.

Fix: the writer sleeps 5 ms between Puts, which is about 200 writes per
second. The property under test (writes keep succeeding while the map
changes) is unchanged. The test now also prints why a map-version probe
failed. This is a real limit of the client design, not only a test problem.
One client process can sustain at most about 16384 / 30 s, or roughly 540
new connections per second, on macOS. The Step 9 benchmarks have to measure
it rather than run into it by accident. See STATUS, "Observations not acted
on".
