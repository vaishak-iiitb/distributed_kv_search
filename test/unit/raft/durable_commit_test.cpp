// Phase 5 (M3b): the leader counts its own log toward a majority only up to
// RaftState::self_durable_index, the part it has fsync'd. Pure core only.

#include <cstdio>
#include <string>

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

// A leader of term 1 in a group of `n` with `entries` entries of its own term.
raft::RaftState Leader(std::size_t n, int entries) {
    raft::RaftState s;
    s.self_id = 0;
    raft::handle(s, 0, raft::ElectionTimeout{}, n);
    for (raft::NodeId peer = 1; peer < n && s.role != raft::Role::kLeader; ++peer) {
        raft::RequestVoteResponse yes;
        yes.term = s.current_term;
        yes.vote_granted = true;
        raft::handle(s, peer, raft::Received<raft::RequestVoteResponse>{yes}, n);
    }
    for (int i = 0; i < entries; ++i) raft::propose(s, "e" + std::to_string(i));
    return s;
}

raft::HandleResult Ack(raft::RaftState& s, raft::NodeId from, raft::LogIndex match, std::size_t n) {
    raft::AppendEntriesResponse r;
    r.term = s.current_term;
    r.success = true;
    r.match_index = match;
    // The first reply from a peer only initialises its next/match index.
    if (s.next_index.find(from) == s.next_index.end()) {
        raft::handle(s, from, raft::Received<raft::AppendEntriesResponse>{r}, n);
    }
    return raft::handle(s, from, raft::Received<raft::AppendEntriesResponse>{r}, n);
}

void test_unsynced_leader_copy_does_not_count() {
    raft::RaftState s = Leader(3, 3);
    CHECK(s.role == raft::Role::kLeader);
    s.self_durable_index = 1;  // only entry 1 is fsync'd on the leader
    Ack(s, 1, 3, 3);           // one follower has all three
    // Majority of 3 = 2: entry 1 is on leader + follower 1; entries 2-3 only on follower 1.
    CHECK(s.commit_index == 1);

    s.self_durable_index = 3;  // the leader's fsync finished
    const raft::HandleResult r = raft::on_leader_log_durable(s, 3);
    CHECK(s.commit_index == 3);
    CHECK(r.to_apply.size() == 2);
}

void test_followers_alone_can_commit_before_leader_fsync() {
    raft::RaftState s = Leader(3, 2);
    s.self_durable_index = 0;
    Ack(s, 1, 2, 3);
    Ack(s, 2, 2, 3);
    CHECK(s.commit_index == 2);  // two followers are a majority of three
}

void test_single_node_commits_only_when_durable() {
    raft::RaftState s;
    s.self_id = 0;
    raft::handle(s, 0, raft::ElectionTimeout{}, 1);
    CHECK(s.role == raft::Role::kLeader);
    s.self_durable_index = 0;
    raft::propose(s, "x");
    CHECK(s.commit_index == 0);  // written, not yet durable
    s.self_durable_index = 1;
    raft::on_leader_log_durable(s, 1);
    CHECK(s.commit_index == 1);
}

void test_unset_means_whole_log_durable() {
    raft::RaftState s = Leader(3, 2);
    CHECK(!s.self_durable_index.has_value());
    Ack(s, 1, 2, 3);
    CHECK(s.commit_index == 2);  // leader + one follower, as before M3b
}

void test_follower_ignores_on_leader_log_durable() {
    raft::RaftState s;
    s.self_id = 1;
    s.self_durable_index = 5;
    const raft::HandleResult r = raft::on_leader_log_durable(s, 3);
    CHECK(r.to_apply.empty());
    CHECK(s.commit_index == 0);
}

}  // namespace

int main() {
    test_unsynced_leader_copy_does_not_count();
    test_followers_alone_can_commit_before_leader_fsync();
    test_single_node_commits_only_when_durable();
    test_unset_means_whole_log_durable();
    test_follower_ignores_on_leader_log_durable();
    if (g_failures == 0) {
        std::printf("durable_commit_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "durable_commit_test: %d check(s) failed\n", g_failures);
    return 1;
}
