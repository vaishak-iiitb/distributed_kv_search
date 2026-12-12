#pragma once
// ShardMap: the cluster topology stored in the metadata group.
// Text encoding (line-safe, no whitespace):
//   SM1;v=<version>;vn=<vnodes>;s=<id>@<raft>/<client>,<raft>/<client>|<id>@...;ck=<16 hex>
// ck = FNV-1a 64 of everything before ";ck=", lowercase hex.
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "sharding/hash_ring.h"

namespace sharding {

struct NodeAddr {
  std::string raft_addr;    // host:port for Raft-to-Raft RPCs
  std::string client_addr;  // host:port for client-facing protocol
};

struct ShardInfo {
  ShardId id = 0;
  std::vector<NodeAddr> nodes;
};

enum class DecodeStatus { kOk, kCorrupt };

struct ShardMap {
  uint64_t version = 0;
  uint32_t vnodes = 128;
  std::vector<ShardInfo> shards;

  bool Validate(std::string* err = nullptr) const;
  const ShardInfo* Find(ShardId id) const;
  std::shared_ptr<const HashRing> BuildRing() const;

  std::string Encode() const;  // requires Validate() == true
  static DecodeStatus Decode(std::string_view text, ShardMap* out);
};

// True if every key has the same owner under both maps. The ring is built
// from exactly vnodes and the SET of shard ids (BuildRing), so comparing
// those two is exact, not a heuristic. There is no data migration, so a map
// change for which this is false would make data unreachable.
bool SameKeyOwnership(const ShardMap& a, const ShardMap& b);

// True if shard `id` exists in both maps with the same nodes, in the same
// order, at the same addresses. Position in the list is the Raft NodeId and
// there are no Raft membership changes, so anything else is unsupported.
bool SameShardMembers(const ShardMap& a, const ShardMap& b, ShardId id);

// Why EVERY shard node would refuse `next` as a successor of `current`, or ""
// if none would: it moves keys (SameKeyOwnership) or changes some shard's
// node list (SameShardMembers). Used by kv_admin publish to refuse such maps
// before they reach the metadata group.
std::string UnsafeMapChange(const ShardMap& current, const ShardMap& next);

}  // namespace sharding