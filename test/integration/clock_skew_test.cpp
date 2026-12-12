// RaftNodeConfig::clock_rate (test-only clock skew for the chaos tests, Step 7)
// really changes how fast a node's timers run. A 3-node group whose nodes all
// run at `rate` elects its first leader once the earliest election timeout
// (300-600 ms of the nodes' time) expires, plus one vote round trip: at rate
// 4 that is 75-150 ms of real time, at rate 0.25 it is 1.2-2.4 s.
// (A 1-node group never elects itself in this codebase: the state machine
// counts votes only when a vote RESPONSE arrives. See STATUS.)

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>

#include "raft/raft_node.h"

namespace {

int g_failures = 0;
#define CHECK(cond)                                                                       \
    do {                                                                                  \
        if (!(cond)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                                 \
        }                                                                                 \
    } while (0)

long MsUntilLeader(double rate, int port_base, const std::string& prefix) {
    namespace fs = std::filesystem;
    std::error_code ec;
    auto clean = [&] {
        for (int i = 0; i < 3; ++i) {
            const std::string p = prefix + std::to_string(i);
            fs::remove(p + ".state", ec);
            fs::remove(p + ".log", ec);
            fs::remove_all(p + ".kv", ec);
        }
    };
    clean();
    std::unique_ptr<raft::RaftNode> nodes[3];
    for (int i = 0; i < 3; ++i) {
        raft::RaftNodeConfig c;
        c.self_id = static_cast<raft::NodeId>(i);
        c.listen_port = port_base + i;
        for (int j = 0; j < 3; ++j) {
            if (j != i) c.peers[static_cast<raft::NodeId>(j)] = raft::PeerAddress{"127.0.0.1", port_base + j};
        }
        const std::string p = prefix + std::to_string(i);
        c.state_path = p + ".state";
        c.log_path = p + ".log";
        c.kv_data_dir = p + ".kv";
        c.election_timeout_min = raft::Duration(300);
        c.election_timeout_max = raft::Duration(600);
        c.heartbeat_interval = raft::Duration(50);
        c.election_timer_seed = 11 + i;
        c.clock_rate = rate;
        nodes[i] = std::make_unique<raft::RaftNode>(c);
    }
    const auto t0 = std::chrono::steady_clock::now();
    for (auto& n : nodes) {
        if (!n->Start()) return -1;
    }
    auto has_leader = [&] {
        for (auto& n : nodes) {
            if (n->CurrentRole() == raft::Role::kLeader) return true;
        }
        return false;
    };
    while (!has_leader() && std::chrono::steady_clock::now() - t0 < std::chrono::seconds(10)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    const long ms = static_cast<long>(
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count());
    for (auto& n : nodes) n->Stop();
    clean();
    return ms;
}

}  // namespace

int main() {
    const long fast = MsUntilLeader(4.0, 41010, "clock_skew_fast");
    const long normal = MsUntilLeader(1.0, 41020, "clock_skew_normal");
    const long slow = MsUntilLeader(0.25, 41030, "clock_skew_slow");
    std::printf("time to first leader (3 nodes): rate 4 -> %ld ms, rate 1 -> %ld ms, rate 0.25 -> %ld ms\n", fast, normal,
                slow);
    CHECK(fast >= 0 && fast < 250);          // 75-150 ms + polling slack
    CHECK(normal >= 300 && normal < 800);    // 300-600 ms + a vote round trip
    CHECK(slow >= 1200 && slow < 3500);      // 1.2-2.4 s
    {
        raft::RaftNodeConfig bad;
        bad.clock_rate = 0;
        bad.listen_port = 41004;
        bad.state_path = "clock_skew_bad.state";
        bad.log_path = "clock_skew_bad.log";
        bad.kv_data_dir = "clock_skew_bad.kv";
        raft::RaftNode node(bad);
        CHECK(!node.Start());  // a non-positive rate is refused
        std::error_code ec;
        std::filesystem::remove("clock_skew_bad.state", ec);
        std::filesystem::remove("clock_skew_bad.log", ec);
        std::filesystem::remove_all("clock_skew_bad.kv", ec);
    }
    if (g_failures == 0) {
        std::printf("clock_skew_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "clock_skew_test: %d check(s) failed\n", g_failures);
    return 1;
}
