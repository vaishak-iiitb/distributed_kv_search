// Regression test for flag B: "a deposed leader that has not noticed it was
// replaced must not answer reads from stale state".
//
// Three real RaftNodes + ClientServers in ONE process (real sockets). Per
// trial:
//   1. Write k = v1 through the leader L.
//   2. Partition L from both followers (RaftNode::SetBlockedPeers drops every
//      Raft message in both directions). L keeps believing it is the leader:
//      nothing tells it otherwise.
//   3. The two followers elect a new leader; write k = v2 through it. The
//      write is acknowledged, so from now on a linearizable read must return
//      v2.
//   4. GET k directly at L's client port. Before the fix L answers
//      "VALUE v1" (stale). With ReadIndex, L cannot get a majority to confirm
//      its leadership, so it must answer TIMEOUT (or NOT_LEADER), never v1.
//   5. GET k at the new majority's FOLLOWER. A node that is not the leader
//      must redirect (NOT_LEADER), never answer from its local state: a
//      client that probed LEADER just before the node stepped down would
//      otherwise get a possibly stale local read.
//   6. Heal the partition; a client read must return v2, and the new
//      leader must keep serving reads (ReadIndex is live, not just safe).
//
// Unlike read_after_failover_test, nothing here depends on timing luck: the
// partition is total, so before the fix step 4 fails every time.

#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "net/line_client.h"
#include "raft/client_server.h"
#include "raft/raft_node.h"
#include "sharding/raft_group_client.h"

namespace {

using namespace std::chrono_literals;
namespace fs = std::filesystem;

int g_failures = 0;
#define CHECK(cond)                                                                       \
    do {                                                                                  \
        if (!(cond)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                                 \
        }                                                                                 \
    } while (0)

constexpr int kNodes = 3;
constexpr int kTrials = 3;
constexpr int kPortBase = 34000;  // + trial * 20 + {0..2} raft, {10..12} client

struct Node {
    int raft_port = 0, client_port = 0;
    std::unique_ptr<raft::RaftNode> raft;
    std::unique_ptr<raft::ClientServer> server;
};

std::string Ask(int port, const std::string& line, int timeout_ms) {
    const auto r = net::LineClient::RoundTrip("127.0.0.1", port, line, timeout_ms);
    return r.has_value() ? *r : std::string("<no reply>");
}

// First node in `candidates` that answers the LEADER probe with "LEADER".
int FindLeader(const std::vector<Node>& nodes, const std::vector<int>& candidates,
               std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        for (int i : candidates) {
            if (Ask(nodes[i].client_port, "LEADER", 200) == "LEADER") return i;
        }
        std::this_thread::sleep_for(50ms);
    }
    return -1;
}

sharding::RaftGroupClient MakeClient(const std::vector<Node>& nodes, const std::vector<int>& which) {
    std::vector<sharding::Endpoint> endpoints;
    for (int i : which) endpoints.push_back({"127.0.0.1", nodes[i].client_port});
    sharding::RaftGroupClientOptions options;
    options.overall_timeout_ms = 15000;
    return sharding::RaftGroupClient(endpoints, options);
}

void RunTrial(int trial, const std::string& dir) {
    std::vector<Node> nodes(kNodes);
    for (int i = 0; i < kNodes; ++i) {
        nodes[i].raft_port = kPortBase + trial * 20 + i;
        nodes[i].client_port = kPortBase + trial * 20 + 10 + i;
    }
    for (int i = 0; i < kNodes; ++i) {
        raft::RaftNodeConfig c;
        c.self_id = static_cast<raft::NodeId>(i);
        c.listen_port = nodes[i].raft_port;
        const std::string base = dir + "/t" + std::to_string(trial) + "_n" + std::to_string(i);
        c.state_path = base + ".state";
        c.log_path = base + ".log";
        c.kv_data_dir = base + ".kv";
        c.election_timeout_min = raft::Duration(300);
        c.election_timeout_max = raft::Duration(600);
        c.heartbeat_interval = raft::Duration(50);
        c.election_timer_seed = 5000 * (trial + 1) + i + 1;
        std::map<raft::NodeId, raft::PeerAddress> client_peers;
        for (int j = 0; j < kNodes; ++j) {
            if (j == i) continue;
            c.peers[static_cast<raft::NodeId>(j)] = raft::PeerAddress{"127.0.0.1", nodes[j].raft_port};
            client_peers[static_cast<raft::NodeId>(j)] = raft::PeerAddress{"127.0.0.1", nodes[j].client_port};
        }
        nodes[i].raft = std::make_unique<raft::RaftNode>(c);
        CHECK(nodes[i].raft->Start());
        nodes[i].server = std::make_unique<raft::ClientServer>(nodes[i].client_port, nodes[i].raft.get(),
                                                               client_peers);
        CHECK(nodes[i].server->Start());
    }

    const int old_leader = FindLeader(nodes, {0, 1, 2}, 10s);
    CHECK(old_leader >= 0);
    if (old_leader < 0) return;
    std::vector<int> majority;
    for (int i = 0; i < kNodes; ++i) {
        if (i != old_leader) majority.push_back(i);
    }

    // 1. k = v1 through the old leader.
    auto client_all = MakeClient(nodes, {0, 1, 2});
    CHECK(client_all.Put("k", "v1").status == sharding::RaftGroupClient::Status::kOk);

    // 2. Partition the old leader from both followers, both directions.
    std::set<raft::NodeId> majority_ids;
    for (int i : majority) majority_ids.insert(static_cast<raft::NodeId>(i));
    nodes[old_leader].raft->SetBlockedPeers(majority_ids);
    for (int i : majority) {
        nodes[i].raft->SetBlockedPeers({static_cast<raft::NodeId>(old_leader)});
    }

    // 3. The majority elects a new leader; k = v2 is acknowledged through it.
    const int new_leader = FindLeader(nodes, majority, 10s);
    CHECK(new_leader >= 0);
    if (new_leader < 0) return;
    auto client_majority = MakeClient(nodes, majority);
    CHECK(client_majority.Put("k", "v2").status == sharding::RaftGroupClient::Status::kOk);

    // The old leader still believes it leads: that is the dangerous state.
    CHECK(nodes[old_leader].raft->CurrentRole() == raft::Role::kLeader);

    // 4. The deposed leader must not serve the stale value.
    const std::string at_old = Ask(nodes[old_leader].client_port, "GET k", 6000);
    std::printf("trial %d: GET k at deposed leader node %d -> %s\n", trial, old_leader, at_old.c_str());
    CHECK(at_old != "VALUE v1");
    CHECK(at_old == "TIMEOUT" || at_old.rfind("NOT_LEADER", 0) == 0);

    // 5. A follower must redirect instead of reading locally.
    const int follower = majority[0] == new_leader ? majority[1] : majority[0];
    const std::string at_follower = Ask(nodes[follower].client_port, "GET k", 6000);
    std::printf("trial %d: GET k at follower node %d -> %s\n", trial, follower, at_follower.c_str());
    CHECK(at_follower.rfind("NOT_LEADER", 0) == 0);

    // 6. Heal. Reads through a client must see v2, and keep working.
    for (auto& n : nodes) n.raft->SetBlockedPeers({});
    const auto healed = client_all.Get("k");
    CHECK(healed.status == sharding::RaftGroupClient::Status::kOk && healed.value == "v2");
    CHECK(client_all.Put("k2", "w").status == sharding::RaftGroupClient::Status::kOk);
    const auto after = client_all.Get("k2");
    CHECK(after.status == sharding::RaftGroupClient::Status::kOk && after.value == "w");

    for (auto& n : nodes) {
        if (n.server) n.server->Stop();
        if (n.raft) n.raft->Stop();
    }
}

}  // namespace

int main() {
    const std::string dir =
        (fs::temp_directory_path() / ("deposed_leader_read_test_" + std::to_string(::getpid()))).string();
    std::error_code ec;
    fs::remove_all(dir, ec);
    fs::create_directories(dir, ec);

    for (int trial = 0; trial < kTrials; ++trial) RunTrial(trial, dir);

    fs::remove_all(dir, ec);
    if (g_failures == 0) {
        std::printf("deposed_leader_read_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "deposed_leader_read_test: %d check(s) failed\n", g_failures);
    return 1;
}
