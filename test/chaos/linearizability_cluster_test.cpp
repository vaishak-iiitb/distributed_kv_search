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
#include "history.h"
#include "linearizability.h"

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
constexpr int kPortBase = 38000;  // + trial * 20 + {0..2} raft, {10..12} client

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

// The deposed-leader scenario of deposed_leader_read_test, but judged by the
// linearizability checker instead of by a hand-written assertion. Every
// client operation goes into a History; at the end the checker must accept
// it. With ReadIndex removed (test/mutations/readindex-off.patch) the old
// leader answers the read with the overwritten value and the checker must
// REJECT the history: that is the checker's "flags a broken server" test.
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
        c.election_timer_seed = 7000 * (trial + 1) + i + 1;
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

    chaos::History history;
    const int old_leader = FindLeader(nodes, {0, 1, 2}, 10s);
    CHECK(old_leader >= 0);
    if (old_leader < 0) return;
    std::vector<int> majority;
    for (int i = 0; i < kNodes; ++i) {
        if (i != old_leader) majority.push_back(i);
    }

    auto client_all = MakeClient(nodes, {0, 1, 2});
    history.Put(client_all, 1, "k", "v1");
    history.Get(client_all, 1, "k");
    history.Put(client_all, 1, "other", "o1");

    // Partition the leader away from both followers, in both directions.
    std::set<raft::NodeId> majority_ids;
    for (int i : majority) majority_ids.insert(static_cast<raft::NodeId>(i));
    nodes[old_leader].raft->SetBlockedPeers(majority_ids);
    for (int i : majority) nodes[i].raft->SetBlockedPeers({static_cast<raft::NodeId>(old_leader)});

    const int new_leader = FindLeader(nodes, majority, 10s);
    CHECK(new_leader >= 0);
    if (new_leader < 0) return;
    auto client_majority = MakeClient(nodes, majority);
    history.Put(client_majority, 2, "k", "v2");
    history.Get(client_majority, 2, "other");

    // A client that still talks to the old leader reads k. Raw wire request:
    // the old leader still believes it leads, so a RaftGroupClient would
    // also pick it.
    {
        const std::int64_t t0 = chaos::NowNs();
        const std::string reply = Ask(nodes[old_leader].client_port, "GET k", 6000);
        const std::int64_t t1 = chaos::NowNs();
        lin::Op op{3, lin::OpKind::kGet, "k", "", t0, t1, lin::Outcome::kAmbiguous};
        if (reply.rfind("VALUE ", 0) == 0) {
            op.outcome = lin::Outcome::kOk;
            op.value = reply.substr(6);
        } else if (reply == "NOT_FOUND") {
            op.outcome = lin::Outcome::kNotFound;
        }
        history.AddRaw(op);
        std::printf("trial %d: GET k at deposed leader node %d -> %s\n", trial, old_leader, reply.c_str());
    }

    for (auto& n : nodes) n.raft->SetBlockedPeers({});
    history.Get(client_all, 1, "k");
    history.Delete(client_all, 1, "other");
    history.Get(client_all, 1, "other");

    const lin::Verdict v = lin::Check(history.Ops());
    std::printf("trial %d: %zu ops -> %s\n", trial, history.Ops().size(),
                v.unknown ? "UNKNOWN" : (v.linearizable ? "linearizable" : "NOT LINEARIZABLE"));
    if (!v.linearizable) std::printf("%s", v.explanation.c_str());
    CHECK(!v.unknown);
    CHECK(v.linearizable);

    for (auto& n : nodes) {
        if (n.server) n.server->Stop();
        if (n.raft) n.raft->Stop();
    }
}

}  // namespace

int main() {
    const std::string dir =
        (fs::temp_directory_path() / ("linearizability_cluster_test_" + std::to_string(::getpid()))).string();
    std::error_code ec;
    fs::remove_all(dir, ec);
    fs::create_directories(dir, ec);

    for (int trial = 0; trial < kTrials; ++trial) RunTrial(trial, dir);

    fs::remove_all(dir, ec);
    if (g_failures == 0) {
        std::printf("linearizability_cluster_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "linearizability_cluster_test: %d check(s) failed\n", g_failures);
    return 1;
}
