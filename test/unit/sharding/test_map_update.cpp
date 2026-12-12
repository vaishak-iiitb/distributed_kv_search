// Unit tests for sharding::EvaluateMapUpdate: which newer shard maps a
// running shard node may switch to (Step 4, live map refresh).

#include <cstdio>
#include <string>

#include "sharding/shard_map.h"
#include "sharding/shard_node.h"

namespace {

int g_failures = 0;
#define CHECK(cond)                                                                       \
    do {                                                                                  \
        if (!(cond)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                                 \
        }                                                                                 \
    } while (0)

using sharding::EvaluateMapUpdate;
using sharding::MapUpdateDecision;
using sharding::ShardMap;

// Three shards x three nodes, vnodes 64.
ShardMap Base() {
    ShardMap m;
    m.version = 5;
    m.vnodes = 64;
    for (sharding::ShardId s = 0; s < 3; ++s) {
        sharding::ShardInfo info;
        info.id = s;
        for (int n = 0; n < 3; ++n) {
            const int p = 9000 + static_cast<int>(s) * 10 + n;
            info.nodes.push_back({"10.0.0.1:" + std::to_string(p), "10.0.0.1:" + std::to_string(p + 100)});
        }
        m.shards.push_back(info);
    }
    return m;
}

MapUpdateDecision Decide(const ShardMap& candidate, sharding::ShardId self = 1) {
    return EvaluateMapUpdate(Base(), candidate, self).decision;
}

void test_older_or_equal_version_is_ignored() {
    ShardMap same = Base();
    CHECK(Decide(same) == MapUpdateDecision::kIgnoreNotNewer);
    ShardMap older = Base();
    older.version = 4;
    older.vnodes = 128;  // even a "different" older map is ignored: never go back
    CHECK(Decide(older) == MapUpdateDecision::kIgnoreNotNewer);
}

void test_pure_version_bump_is_accepted() {
    ShardMap m = Base();
    m.version = 6;
    const auto v = EvaluateMapUpdate(Base(), m, 1);
    CHECK(v.decision == MapUpdateDecision::kAccept);
    CHECK(v.reason.empty());
}

// Another shard's addresses do not affect who owns which key, nor our own
// Raft group, so the node can follow.
void test_other_shards_addresses_may_change() {
    ShardMap m = Base();
    m.version = 6;
    m.shards[2].nodes[0] = {"10.0.0.9:7000", "10.0.0.9:7100"};
    CHECK(Decide(m, 1) == MapUpdateDecision::kAccept);
}

void test_own_shard_address_change_is_refused() {
    ShardMap m = Base();
    m.version = 6;
    m.shards[1].nodes[2].client_addr = "10.0.0.2:9999";
    const auto v = EvaluateMapUpdate(Base(), m, 1);
    CHECK(v.decision == MapUpdateDecision::kRefuseMembershipChange);
    CHECK(v.reason.find("node list of shard 1") != std::string::npos);
}

// Same addresses in a different order would renumber the Raft NodeIds.
void test_own_shard_reordered_is_refused() {
    ShardMap m = Base();
    m.version = 6;
    std::swap(m.shards[1].nodes[0], m.shards[1].nodes[1]);
    CHECK(Decide(m, 1) == MapUpdateDecision::kRefuseMembershipChange);
}

void test_own_shard_grown_or_removed_is_refused() {
    ShardMap grown = Base();
    grown.version = 6;
    grown.shards[1].nodes.push_back({"10.0.0.1:9050", "10.0.0.1:9150"});
    CHECK(Decide(grown, 1) == MapUpdateDecision::kRefuseMembershipChange);

    ShardMap removed = Base();
    removed.version = 6;
    removed.shards.erase(removed.shards.begin() + 1);
    CHECK(Decide(removed, 1) == MapUpdateDecision::kRefuseMembershipChange);
}

void test_vnode_change_is_refused_as_ownership_change() {
    ShardMap m = Base();
    m.version = 6;
    m.vnodes = 128;
    const auto v = EvaluateMapUpdate(Base(), m, 1);
    CHECK(v.decision == MapUpdateDecision::kRefuseOwnershipChange);
    CHECK(v.reason.find("no data migration") != std::string::npos);
}

void test_adding_or_removing_another_shard_is_refused() {
    ShardMap added = Base();
    added.version = 6;
    sharding::ShardInfo extra;
    extra.id = 7;
    extra.nodes = {{"10.0.0.3:1", "10.0.0.3:2"}};
    added.shards.push_back(extra);
    CHECK(Decide(added, 1) == MapUpdateDecision::kRefuseOwnershipChange);

    ShardMap removed = Base();
    removed.version = 6;
    removed.shards.erase(removed.shards.begin());  // shard 0 gone; we are shard 1
    CHECK(Decide(removed, 1) == MapUpdateDecision::kRefuseOwnershipChange);
}

void test_invalid_map_is_refused() {
    ShardMap m = Base();
    m.version = 6;
    m.shards[2].id = 1;  // duplicate shard id
    CHECK(Decide(m, 1) == MapUpdateDecision::kRefuseBadMap);
}

// The rule the checks above rely on: if vnodes and the shard id set match,
// every key has the same owner in both rings.
void test_accepted_maps_really_keep_every_key_owner() {
    ShardMap m = Base();
    m.version = 6;
    m.shards[0].nodes[1] = {"10.0.0.8:1", "10.0.0.8:2"};
    CHECK(Decide(m, 1) == MapUpdateDecision::kAccept);
    const auto a = Base().BuildRing();
    const auto b = m.BuildRing();
    for (int i = 0; i < 5000; ++i) {
        const std::string key = "key-" + std::to_string(i);
        CHECK(a->Lookup(key) == b->Lookup(key));
    }
}

}  // namespace

// kv_admin publish refuses (exit 5) exactly the maps EVERY node refuses.
void test_unsafe_map_change_matches_what_nodes_refuse() {
    const ShardMap base = Base();
    ShardMap bump = base;
    bump.version = 6;
    CHECK(sharding::UnsafeMapChange(base, bump).empty());

    ShardMap vn = bump;
    vn.vnodes = 128;
    CHECK(sharding::UnsafeMapChange(base, vn).find("moves keys") != std::string::npos);

    ShardMap more = bump;
    more.shards.push_back(sharding::ShardInfo{3, {{"10.0.0.1:9030", "10.0.0.1:9130"}}});
    CHECK(sharding::UnsafeMapChange(base, more).find("moves keys") != std::string::npos);

    ShardMap moved = bump;
    moved.shards[2].nodes[1].client_addr = "10.0.0.9:9121";
    CHECK(sharding::UnsafeMapChange(base, moved).find("shard 2") != std::string::npos);

    // Agreement with the per-node rule: a map UnsafeMapChange accepts is
    // accepted by every node, and one it refuses is refused by at least the
    // nodes of the affected shard.
    for (const ShardMap* m : {&bump, &vn, &more, &moved}) {
        const bool safe = sharding::UnsafeMapChange(base, *m).empty();
        bool all_accept = true;
        for (const auto& shard : base.shards) {
            all_accept = all_accept && EvaluateMapUpdate(base, *m, shard.id).decision == MapUpdateDecision::kAccept;
        }
        CHECK(safe == all_accept);
    }
}

int main() {
    test_older_or_equal_version_is_ignored();
    test_pure_version_bump_is_accepted();
    test_other_shards_addresses_may_change();
    test_own_shard_address_change_is_refused();
    test_own_shard_reordered_is_refused();
    test_own_shard_grown_or_removed_is_refused();
    test_vnode_change_is_refused_as_ownership_change();
    test_adding_or_removing_another_shard_is_refused();
    test_invalid_map_is_refused();
    test_accepted_maps_really_keep_every_key_owner();
    test_unsafe_map_change_matches_what_nodes_refuse();
    if (g_failures == 0) {
        std::printf("test_map_update: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "test_map_update: %d check(s) failed\n", g_failures);
    return 1;
}
