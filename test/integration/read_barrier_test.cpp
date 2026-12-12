// Deterministic regression test for the flag #2 READ BARRIER on its own.
//
// read_after_failover_test catches the original flag #2 bug (no no-op, no
// barrier) every time, but it catches "no-op kept, barrier removed" only by
// luck: the new leader's no-op usually commits within one round trip, long
// before the client's GET arrives (mutation record in docs/mutations.md).
// This test builds, with fault injection, the exact state in which only the
// barrier stands between a client and a stale read:
//
//   nodes: L (leader), A and B (followers)
//   1. Cut L <-> B. Put k = v through L. It commits with A's ack (L + A is a
//      majority) and the client is told OK. A holds k, but learns that k is
//      committed only from L's NEXT AppendEntries.
//   2. At once (well inside one heartbeat interval) cut L off from everyone,
//      so A never learns that k is committed. On B, also drop every
//      AppendEntries reply B sends to A; votes still pass.
//   3. A and B elect a new leader. It must be A: B's log lacks k, so A
//      refuses to vote for B (election restriction), while B votes for A.
//   4. A appends its no-op, but B's replies never arrive, so A can commit
//      neither the no-op nor k. A has k in its log and NOT in its state
//      machine.
//   5. GET k at A. With the barrier, A must not answer from its state
//      machine. Without it, A answers NOT_FOUND for a write that was
//      acknowledged: a stale read. 5a checks this through
//      RaftNode::GetFromLeader directly; 5b checks the wire path, where A
//      loses leadership while the read waits (Bug E, see the doc).
//   6. Heal; a client read returns v.
//
// The one timing assumption is in step 2: cutting L off must happen before
// L's next heartbeat (500 ms here). It happens about 1 ms after the Put
// returns.

#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <variant>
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
constexpr int kTrials = 2;
constexpr int kPortBase = 35000;  // + trial * 20 + {0..2} raft, {10..12} client

struct Node {
    int raft_port = 0, client_port = 0;
    std::unique_ptr<raft::RaftNode> raft;
    std::unique_ptr<raft::ClientServer> server;
};

std::string Ask(int port, const std::string& line, int timeout_ms) {
    const auto r = net::LineClient::RoundTrip("127.0.0.1", port, line, timeout_ms);
    return r.has_value() ? *r : std::string("<no reply>");
}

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

raft::NodeId Id(int i) { return static_cast<raft::NodeId>(i); }

void RunTrial(int trial, const std::string& dir) {
    std::vector<Node> nodes(kNodes);
    for (int i = 0; i < kNodes; ++i) {
        nodes[i].raft_port = kPortBase + trial * 20 + i;
        nodes[i].client_port = kPortBase + trial * 20 + 10 + i;
    }
    for (int i = 0; i < kNodes; ++i) {
        raft::RaftNodeConfig c;
        c.self_id = Id(i);
        c.listen_port = nodes[i].raft_port;
        const std::string base = dir + "/t" + std::to_string(trial) + "_n" + std::to_string(i);
        c.state_path = base + ".state";
        c.log_path = base + ".log";
        c.kv_data_dir = base + ".kv";
        // Slow heartbeats: the window in step 2 is one heartbeat interval.
        c.heartbeat_interval = raft::Duration(500);
        c.election_timeout_min = raft::Duration(1000);
        c.election_timeout_max = raft::Duration(2000);
        c.election_timer_seed = 7000 * (trial + 1) + i + 1;
        std::map<raft::NodeId, raft::PeerAddress> client_peers;
        for (int j = 0; j < kNodes; ++j) {
            if (j == i) continue;
            c.peers[Id(j)] = raft::PeerAddress{"127.0.0.1", nodes[j].raft_port};
            client_peers[Id(j)] = raft::PeerAddress{"127.0.0.1", nodes[j].client_port};
        }
        nodes[i].raft = std::make_unique<raft::RaftNode>(c);
        CHECK(nodes[i].raft->Start());
        nodes[i].server = std::make_unique<raft::ClientServer>(nodes[i].client_port, nodes[i].raft.get(),
                                                               client_peers);
        CHECK(nodes[i].server->Start());
    }

    const int L = FindLeader(nodes, {0, 1, 2}, 15s);
    CHECK(L >= 0);
    if (L < 0) return;
    const int A = (L + 1) % kNodes;
    const int B = (L + 2) % kNodes;
    std::this_thread::sleep_for(1200ms);  // both followers have heard from L

    // 1. Cut L <-> B, then Put through L (commits with A's ack).
    nodes[L].raft->SetBlockedPeers({Id(B)});
    nodes[B].raft->SetBlockedPeers({Id(L)});
    sharding::RaftGroupClientOptions options;
    options.overall_timeout_ms = 5000;
    sharding::RaftGroupClient client_l({{"127.0.0.1", nodes[L].client_port}}, options);
    const auto put = client_l.Put("k", "v");
    CHECK(put.status == sharding::RaftGroupClient::Status::kOk);

    // 2. Immediately isolate L completely; on B also drop replies to A.
    nodes[L].raft->SetBlockedPeers({Id(A), Id(B)});
    nodes[A].raft->SetBlockedPeers({Id(L)});
    nodes[B].raft->SetDropFilter([L, A](raft::NodeId peer, const raft::Message& m, bool outgoing) {
        if (peer == Id(L)) return true;
        return outgoing && peer == Id(A) && std::holds_alternative<raft::AppendEntriesResponse>(m);
    });
    if (put.status != sharding::RaftGroupClient::Status::kOk) return;

    // 3. A must become the new leader (B lacks k, so A never votes for B).
    const int new_leader = FindLeader(nodes, {A, B}, 20s);
    std::printf("trial %d: old leader %d, new leader %d (A=%d, B=%d)\n", trial, L, new_leader, A, B);
    CHECK(new_leader == A);

    // 5a. The barrier itself. A holds k in its log but cannot commit it, so
    // it must not read k from its state machine. Asked directly with a short
    // timeout (well before B's election timer can fire, see 5b), A must
    // answer kNotReady. Without the barrier it answers kNotFound: stale.
    const auto direct = nodes[A].raft->GetFromLeader("k", raft::Duration(300));
    std::printf("trial %d: GetFromLeader(k) at new leader %d -> status %d\n", trial, A,
                static_cast<int>(direct.status));
    CHECK(direct.status == raft::RaftNode::ReadStatus::kNotReady);

    // 5b. The same read over the wire (Bug E). ClientServer waits up to
    // propose_timeout (2 s). Meanwhile B, whose AppendEntries all fail the
    // log check (it lacks k), never resets its election timer and starts an
    // election, so A steps down WHILE the read waits. The reply must then be
    // a redirect or TIMEOUT, never an answer from A's state machine
    // (NOT_FOUND here, for a write that was acknowledged).
    const std::string at_a = Ask(nodes[A].client_port, "GET k", 6000);
    std::printf("trial %d: GET k at %d over the wire -> %s\n", trial, A, at_a.c_str());
    CHECK(at_a == "TIMEOUT" || at_a.rfind("NOT_LEADER", 0) == 0);

    // 6. Heal; the acknowledged write is readable.
    for (auto& n : nodes) n.raft->SetDropFilter(nullptr);
    sharding::RaftGroupClient client_all(
        {{"127.0.0.1", nodes[0].client_port}, {"127.0.0.1", nodes[1].client_port},
         {"127.0.0.1", nodes[2].client_port}},
        sharding::RaftGroupClientOptions{3000, 20000, 50, 0});
    const auto got = client_all.Get("k");
    CHECK(got.status == sharding::RaftGroupClient::Status::kOk && got.value == "v");

    for (auto& n : nodes) {
        if (n.server) n.server->Stop();
        if (n.raft) n.raft->Stop();
    }
}

}  // namespace

int main() {
    const std::string dir =
        (fs::temp_directory_path() / ("read_barrier_test_" + std::to_string(::getpid()))).string();
    std::error_code ec;
    fs::remove_all(dir, ec);
    fs::create_directories(dir, ec);

    for (int trial = 0; trial < kTrials; ++trial) RunTrial(trial, dir);

    fs::remove_all(dir, ec);
    if (g_failures == 0) {
        std::printf("read_barrier_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "read_barrier_test: %d check(s) failed\n", g_failures);
    return 1;
}
