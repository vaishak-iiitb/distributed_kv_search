// A follower must not start elections while it keeps hearing from the
// current leader, even if every AppendEntries fails its log check.
//
// Raft Figure 2: a follower converts to candidate only if the election
// timeout elapses "without receiving AppendEntries RPC from current leader".
// Before this fix RaftNode restarted the timer only on a SUCCESSFUL
// AppendEntries (docs/STATUS.md, "Observations not acted on"). A follower
// whose log is far behind fails every check until the leader has walked
// next_index back far enough; if that takes longer than an election
// timeout, the follower starts an election. Its log is behind, so it cannot
// win, but its higher term makes the real leader step down: a disruption
// caused by a healthy follower.
//
// The test makes the slow backup deterministic:
//   1. Elect a leader in a 3-node group, write 30 entries, and wait until
//      all 3 nodes have them, so the leader's next_index for node C is 31.
//   2. Stop C, delete its log and KV data (its term/vote file stays: a
//      replaced disk), and restart it. C's log is now empty.
//   3. Drop every FAILED AppendEntriesResponse that C sends. The leader
//      never learns it has to back up, so every heartbeat C receives fails
//      its log check. This stands in for a backup that takes longer than an
//      election timeout (a long log on a slow link).
//   4. Watch for 5 s (8 or more election timeouts at 300-600 ms). Expect no
//      term change anywhere and the same leader throughout.
//   5. Remove the filter. C catches up (backing up now works) and holds the
//      data.
//
// Before the fix step 4 sees C's term climb and the leader lose its term.

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <variant>
#include <vector>

#include "raft/raft_node.h"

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

constexpr int kBasePort = 46200;
constexpr int kNodes = 3;
const std::string kPrefix = "timer_reset_scratch";

std::string PathFor(raft::NodeId id, const char* ext) {
    return kPrefix + "_n" + std::to_string(id) + ext;
}

raft::RaftNodeConfig MakeConfig(raft::NodeId id) {
    raft::RaftNodeConfig cfg;
    cfg.self_id = id;
    cfg.listen_port = kBasePort + static_cast<int>(id);
    for (raft::NodeId peer = 0; peer < kNodes; ++peer) {
        if (peer == id) continue;
        cfg.peers[peer] = raft::PeerAddress{"127.0.0.1", kBasePort + static_cast<int>(peer)};
    }
    cfg.state_path = PathFor(id, ".state");
    cfg.log_path = PathFor(id, ".log");
    cfg.kv_data_dir = PathFor(id, ".kv");
    // 300-600 ms, heartbeats every 50 ms. Was 100-200 / 30: a stall of about
    // 100 ms (an F_FULLFSYNC on a busy macOS CI runner while C restarts)
    // was enough for C to time out with heartbeats still arriving, and the
    // test failed in 2 of 3 macOS CI runs (b23d1b1, 89ab5e5). The ratio is
    // kept, and timer-reset-on-success-only (the M1b bug) is still killed.
    cfg.election_timeout_min = raft::Duration(300);
    cfg.election_timeout_max = raft::Duration(600);
    cfg.heartbeat_interval = raft::Duration(50);
    cfg.election_timer_seed = 500 + id;
    return cfg;
}

void RemoveNodeFiles(raft::NodeId id, bool keep_state) {
    std::error_code ec;
    if (!keep_state) fs::remove(PathFor(id, ".state"), ec);
    fs::remove(PathFor(id, ".log"), ec);
    fs::remove_all(PathFor(id, ".kv"), ec);
}

template <typename Pred>
bool WaitUntil(Pred pred, std::chrono::milliseconds limit) {
    const auto deadline = std::chrono::steady_clock::now() + limit;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(10ms);
    }
    return pred();
}

std::optional<int> FindLeader(std::vector<std::unique_ptr<raft::RaftNode>>& nodes) {
    std::optional<int> found;
    for (int i = 0; i < kNodes; ++i) {
        if (nodes[i] && nodes[i]->CurrentRole() == raft::Role::kLeader) {
            if (found) return std::nullopt;  // two claim leadership: not settled
            found = i;
        }
    }
    return found;
}

// Read the term from outside: a node's current term is not exposed by
// RaftNode, but every node's KnownLeaderHint and role are; the persisted
// term/vote file is the authoritative copy, so read that.
std::optional<raft::Term> PersistedTerm(raft::NodeId id) {
    raft::TermVoteStore store(PathFor(id, ".state"));
    const auto loaded = store.Load();
    if (!loaded) return std::nullopt;
    return loaded->current_term;
}

void test_lagging_follower_does_not_disrupt_leader() {
    for (raft::NodeId id = 0; id < kNodes; ++id) RemoveNodeFiles(id, /*keep_state=*/false);

    std::vector<std::unique_ptr<raft::RaftNode>> nodes(kNodes);
    for (raft::NodeId id = 0; id < kNodes; ++id) {
        nodes[id] = std::make_unique<raft::RaftNode>(MakeConfig(id));
        CHECK(nodes[id]->Start());
    }

    std::optional<int> leader;
    CHECK(WaitUntil([&] { return (leader = FindLeader(nodes)).has_value(); }, 3000ms));
    if (!leader) return;

    // 1. 30 entries, on all three nodes.
    for (int i = 0; i < 30; ++i) {
        const auto w = nodes[*leader]->ProposePutAndWait(9, i + 1, "k" + std::to_string(i),
                                                         "v" + std::to_string(i), raft::Duration(2000));
        CHECK(w.committed);
    }
    for (int id = 0; id < kNodes; ++id) {
        CHECK(WaitUntil(
            [&] {
                std::string v;
                return nodes[id]->Get("k29", &v) && v == "v29";
            },
            2000ms));
    }

    // 2. Pick a follower C, stop it, give it an empty log (same term file).
    const int c = (*leader + 1) % kNodes;
    nodes[c]->Stop();
    nodes[c].reset();
    RemoveNodeFiles(c, /*keep_state=*/true);

    nodes[c] = std::make_unique<raft::RaftNode>(MakeConfig(c));
    // 3. Install the filter BEFORE Start so no failure reply ever escapes.
    nodes[c]->SetDropFilter([](raft::NodeId, const raft::Message& m, bool outgoing) {
        if (!outgoing) return false;
        const auto* r = std::get_if<raft::AppendEntriesResponse>(&m);
        return r != nullptr && !r->success;
    });
    CHECK(nodes[c]->Start());

    // Let C hear a few heartbeats, then take the baseline.
    std::this_thread::sleep_for(400ms);
    const auto term_before = PersistedTerm(*leader);
    const auto c_term_before = PersistedTerm(c);
    CHECK(term_before.has_value());

    // 4. 5 s = 8+ election timeouts.
    bool leader_kept = true;
    const auto watch_end = std::chrono::steady_clock::now() + 5000ms;
    while (std::chrono::steady_clock::now() < watch_end) {
        if (nodes[*leader]->CurrentRole() != raft::Role::kLeader) leader_kept = false;
        std::this_thread::sleep_for(20ms);
    }
    const auto term_after = PersistedTerm(*leader);
    const auto c_term_after = PersistedTerm(c);
    std::printf("leader term %llu -> %llu, follower C term %llu -> %llu, leader kept: %s\n",
                static_cast<unsigned long long>(term_before.value_or(0)),
                static_cast<unsigned long long>(term_after.value_or(0)),
                static_cast<unsigned long long>(c_term_before.value_or(0)),
                static_cast<unsigned long long>(c_term_after.value_or(0)), leader_kept ? "yes" : "no");
    CHECK(leader_kept);
    CHECK(term_before == term_after);
    CHECK(c_term_before == c_term_after);

    // 5. Heal: backing up works again and C gets the data back.
    nodes[c]->SetDropFilter({});
    CHECK(WaitUntil(
        [&] {
            std::string v;
            return nodes[c]->Get("k29", &v) && v == "v29";
        },
        3000ms));

    for (auto& n : nodes) {
        if (n) n->Stop();
    }
    nodes.clear();
    for (raft::NodeId id = 0; id < kNodes; ++id) RemoveNodeFiles(id, /*keep_state=*/false);
}

}  // namespace

int main() {
    test_lagging_follower_does_not_disrupt_leader();
    if (g_failures == 0) {
        std::printf("timer_reset_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "timer_reset_test: %d check(s) failed\n", g_failures);
    return 1;
}
