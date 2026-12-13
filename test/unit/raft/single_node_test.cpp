// A Raft group of ONE node must elect itself and commit on its own.
//
// Known limitation #7 (docs/STATUS.md): before this fix a 1-node group never
// became leader. The candidate voted for itself, which is already a majority
// of 1, but the majority was only ever checked when a RequestVoteResponse
// arrived, and with no peers none ever does. Even as leader it could not
// commit: the commit rule ran only when an AppendEntriesResponse arrived.
//
// Phase 5 needs this: membership changes (M9) grow a group from one node,
// and a single-node metadata service is handy for development.
//
// Part 1 drives the pure core (handle / propose). Part 2 runs a real
// RaftNode with no peers: write, read back, restart, read again.

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <string>
#include <thread>

#include "raft/raft_node.h"
#include "raft/state_machine.h"

namespace {

int g_failures = 0;
#define CHECK(cond)                                                                       \
    do {                                                                                  \
        if (!(cond)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                                 \
        }                                                                                 \
    } while (0)

void test_pure_core_elects_and_commits_alone() {
    raft::RaftState s;
    s.self_id = 0;

    const raft::HandleResult r = raft::handle(s, 0, raft::ElectionTimeout{}, /*cluster_size=*/1);
    CHECK(r.became_leader);
    CHECK(s.role == raft::Role::kLeader);
    CHECK(s.current_term == 1);
    CHECK(s.voted_for.has_value() && *s.voted_for == 0);

    const raft::ProposeResult p = raft::propose(s, "x");
    CHECK(p.accepted);
    CHECK(p.index == 1);
    CHECK(s.commit_index == 1);
    CHECK(s.last_applied == 1);
    CHECK(p.to_send.to_apply.size() == 1);
    CHECK(!p.to_send.to_apply.empty() && p.to_send.to_apply[0].command == "x");

    // A second election timeout on a leader changes nothing.
    const raft::HandleResult again = raft::handle(s, 0, raft::ElectionTimeout{}, 1);
    CHECK(!again.became_leader);
    CHECK(s.current_term == 1);
}

void test_three_node_core_unchanged() {
    // With 3 nodes, a timeout still only makes a candidate, and a proposal
    // does not commit until a follower acks it.
    raft::RaftState s;
    s.self_id = 0;
    const raft::HandleResult r = raft::handle(s, 0, raft::ElectionTimeout{}, 3);
    CHECK(!r.became_leader);
    CHECK(s.role == raft::Role::kCandidate);

    raft::RequestVoteResponse yes;
    yes.term = s.current_term;
    yes.vote_granted = true;
    const raft::HandleResult won = raft::handle(s, 1, raft::Received<raft::RequestVoteResponse>{yes}, 3);
    CHECK(won.became_leader);

    const raft::ProposeResult p = raft::propose(s, "y");
    CHECK(p.accepted);
    CHECK(s.commit_index == 0);
    CHECK(p.to_send.to_apply.empty());
}

void RemoveAll(const std::string& prefix) {
    std::error_code ec;
    std::filesystem::remove(prefix + ".state", ec);
    std::filesystem::remove(prefix + ".log", ec);
    std::filesystem::remove_all(prefix + ".kv", ec);
}

raft::RaftNodeConfig OneNodeConfig(const std::string& prefix) {
    raft::RaftNodeConfig cfg;
    cfg.self_id = 0;
    cfg.listen_port = 46100;
    cfg.state_path = prefix + ".state";
    cfg.log_path = prefix + ".log";
    cfg.kv_data_dir = prefix + ".kv";
    cfg.election_timeout_min = raft::Duration(100);
    cfg.election_timeout_max = raft::Duration(200);
    cfg.heartbeat_interval = raft::Duration(30);
    cfg.election_timer_seed = 7;
    return cfg;
}

bool WaitForLeader(raft::RaftNode& node, std::chrono::milliseconds limit) {
    const auto deadline = std::chrono::steady_clock::now() + limit;
    while (std::chrono::steady_clock::now() < deadline) {
        if (node.CurrentRole() == raft::Role::kLeader) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return node.CurrentRole() == raft::Role::kLeader;
}

void test_raft_node_alone_writes_and_reads() {
    const std::string prefix = "single_node_scratch";
    RemoveAll(prefix);
    {
        raft::RaftNode node(OneNodeConfig(prefix));
        CHECK(node.Start());
        CHECK(WaitForLeader(node, std::chrono::milliseconds(2000)));

        for (int i = 0; i < 20; ++i) {
            const auto w = node.ProposePutAndWait(1, i + 1, "k" + std::to_string(i),
                                                  "v" + std::to_string(i), raft::Duration(1000));
            CHECK(w.committed);
        }
        const auto r = node.GetFromLeader("k7", raft::Duration(1000));
        CHECK(r.status == raft::RaftNode::ReadStatus::kFound);
        CHECK(r.value == "v7");
        node.Stop();
    }
    {
        // Restart: elects itself again and still has the data.
        raft::RaftNode node(OneNodeConfig(prefix));
        CHECK(node.Start());
        CHECK(WaitForLeader(node, std::chrono::milliseconds(2000)));
        const auto r = node.GetFromLeader("k19", raft::Duration(1000));
        CHECK(r.status == raft::RaftNode::ReadStatus::kFound);
        CHECK(r.value == "v19");
        node.Stop();
    }
    RemoveAll(prefix);
}

}  // namespace

int main() {
    test_pure_core_elects_and_commits_alone();
    test_three_node_core_unchanged();
    test_raft_node_alone_writes_and_reads();
    if (g_failures == 0) {
        std::printf("single_node_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "single_node_test: %d check(s) failed\n", g_failures);
    return 1;
}
