#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "raft/client_server.h"
#include "raft/raft_node.h"
#include "sharding/hash_ring.h"
#include "sharding/raft_group_client.h"
#include "sharding/shard_map.h"

namespace sharding {

struct ShardNodeConfig {
    // Which shard this process serves, and which member of that shard it is.
    // node_index is the position in the shard's node list in the published
    // ShardMap, and it BECOMES the Raft NodeId. See the "node order is
    // identity" note in the Step 4 guide before ever reordering a node list.
    ShardId shard_id = 0;
    std::size_t node_index = 0;

    // Client-facing addresses of the metadata group's nodes.
    std::vector<Endpoint> metadata_endpoints;

    // Directory for this node's Raft state, Raft log and KV engine.
    std::string data_dir;

    // How long Start() keeps waiting for a shard map to be published and
    // reachable. 0 = wait forever (the production default: a shard node
    // started before the metadata group is up should simply wait).
    std::chrono::milliseconds bootstrap_timeout{0};
    std::chrono::milliseconds bootstrap_retry_interval{200};

    // Per-Fetch budget during bootstrap, so one dead metadata node cannot
    // stall the retry loop (or a cancel request) for long.
    RaftGroupClientOptions metadata_options = MakeBootstrapOptions();

    // Live map refresh (Step 4). After Start() succeeds, a background thread
    // fetches the shard map every map_refresh_interval and installs a newer
    // version if EvaluateMapUpdate() accepts it. 0 disables refreshing.
    std::chrono::milliseconds map_refresh_interval{1000};
    RaftGroupClientOptions refresh_options = MakeRefreshOptions();

    // Where refresh decisions are reported. Refusals are reported at error
    // level ("ERROR ..."), once per refused version. Empty = stderr.
    std::function<void(const std::string& line)> log;

    raft::Duration election_timeout_min = raft::Duration(150);
    raft::Duration election_timeout_max = raft::Duration(300);
    raft::Duration heartbeat_interval = raft::Duration(50);

    // Short budget: Stop() waits for an in-flight refresh fetch to finish.
    static RaftGroupClientOptions MakeRefreshOptions() {
        RaftGroupClientOptions o;
        o.attempt_timeout_ms = 500;
        o.overall_timeout_ms = 1500;
        o.retry_backoff_ms = 50;
        return o;
    }

    static RaftGroupClientOptions MakeBootstrapOptions() {
        RaftGroupClientOptions o;
        o.attempt_timeout_ms = 1000;
        o.overall_timeout_ms = 3000;
        o.retry_backoff_ms = 50;
        return o;
    }
};

enum class StartStatus {
    kOk,
    kNoMapPublished,   // bootstrap_timeout elapsed: unreachable or nothing published
    kCancelled,        // CancelBootstrap() was called
    kBadMap,           // fetched map fails Decode / Validate / consistency checks
    kUnknownShard,     // the map has no shard with our shard_id
    kBadNodeIndex,     // our shard has no node at node_index
    kBadAddress,       // a node address in the map is not "host:port"
    kDataDirFailed,
    kRaftStartFailed,
    kClientServerStartFailed,
};

const char* ToString(StartStatus status);

// Live map refresh: may a running shard node switch from `current` to
// `candidate`? Pure, so every rule is unit-tested (test_map_update).
//
// There is no data migration and no Raft membership change in this project,
// so the only safe updates are ones that change NEITHER this shard's own
// membership NOR which shard owns which key:
//   kIgnoreNotNewer         candidate.version <= current.version (never go back)
//   kRefuseBadMap           candidate fails Validate()
//   kRefuseMembershipChange our shard is missing, or its node list differs in
//                           size or in any address at any position. Position
//                           is the Raft NodeId ("node order is identity").
//   kRefuseOwnershipChange  vnodes or the SET of shard ids differs. The ring
//                           is built from exactly these two inputs, so if
//                           they match, every key keeps its owner.
//   kAccept                 anything else (e.g. a version bump, or another
//                           shard's addresses changed).
enum class MapUpdateDecision {
    kIgnoreNotNewer,
    kAccept,
    kRefuseBadMap,
    kRefuseMembershipChange,
    kRefuseOwnershipChange,
};
struct MapUpdateVerdict {
    MapUpdateDecision decision = MapUpdateDecision::kIgnoreNotNewer;
    std::string reason;  // human-readable; empty for kAccept / kIgnoreNotNewer
};
MapUpdateVerdict EvaluateMapUpdate(const ShardMap& current, const ShardMap& candidate,
                                   ShardId self);

// One member of one data shard: fetches the shard map, derives its own Raft
// and client addresses and its peers from it, starts a RaftNode + ClientServer,
// and installs a key guard that rejects keys the shard does not own.
class ShardNode {
public:
    explicit ShardNode(ShardNodeConfig config);
    ~ShardNode();

    ShardNode(const ShardNode&) = delete;
    ShardNode& operator=(const ShardNode&) = delete;

    // Blocks until the node is serving, or fails. Call at most once.
    StartStatus Start();

    // Stops serving. Idempotent.
    void Stop();

    // Makes a blocked Start() return kCancelled. A plain atomic store, so
    // it is safe to call from a signal handler.
    void CancelBootstrap() { cancelled_.store(true); }

    // Human-readable reason for the last failure or retry (empty if none).
    const std::string& detail() const { return detail_; }

    // The map version this node enforces (and reports in WRONG_SHARD).
    std::uint64_t map_version() const { return map_version_.load(); }
    raft::RaftNode* raft_node() { return raft_node_.get(); }

    // Live map refresh counters, for tests and diagnostics.
    std::uint64_t maps_accepted() const { return maps_accepted_.load(); }
    std::uint64_t maps_refused() const { return maps_refused_.load(); }
    std::string last_refusal();

private:
    // Builds the ownership ring of `map` and installs it as the key guard,
    // reporting `map.version` in WRONG_SHARD. Atomic for in-flight requests:
    // each request uses whichever guard it picked up (ClientServer::SetKeyGuard).
    void InstallKeyGuard(const ShardMap& map);
    void RefreshLoop();
    void Log(const std::string& line);

    ShardNodeConfig config_;
    std::atomic<bool> cancelled_{false};
    std::string detail_;
    std::atomic<std::uint64_t> map_version_{0};

    // Refresh state. current_map_ and last_refused_version_ are touched only
    // by Start() (before the thread exists) and then by the refresh thread.
    ShardMap current_map_;
    std::uint64_t last_refused_version_ = 0;
    std::atomic<std::uint64_t> maps_accepted_{0};
    std::atomic<std::uint64_t> maps_refused_{0};
    std::mutex refresh_mutex_;  // guards stopping_ and last_refusal_
    std::condition_variable refresh_cv_;
    bool stopping_ = false;
    std::string last_refusal_;
    std::thread refresh_thread_;

    // Declared raft_node_ first, client_server_ second: members are
    // destroyed in reverse, so the ClientServer (which holds a raw pointer
    // to the RaftNode) always dies before the node it talks to.
    std::unique_ptr<raft::RaftNode> raft_node_;
    std::unique_ptr<raft::ClientServer> client_server_;
};

}  // namespace sharding