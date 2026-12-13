// Phase 5 (M3c): batched AppendEntries, at most one outstanding per peer.
//
// Before M3c every propose() broadcast its own one-entry AppendEntries, and
// every ack that advanced match_index sent the entry at next_index again:
// about two one-entry requests per entry per follower, and the leader's
// sends were reordered on the way, so followers rejected 1.0-1.8 of them per
// write (docs/phase5/sharding-scaling.md). Now:
//   - build_append_entries(state, next) carries entries [next, ...] up to
//     max_batch_entries and max_batch_bytes, at least one;
//   - a peer with a request in flight gets nothing from propose(); the
//     entries go in one batch when that request is answered;
//   - a lost request is recovered by a heartbeat (RaftNode builds it with
//     build_append_entries).

#include <cstdio>
#include <random>
#include <string>

#include "raft/fake_cluster.h"
#include "raft/state_machine.h"

using namespace raft;

static int g_failures = 0;
#define CHECK(cond)                                                                       \
    do {                                                                                  \
        if (!(cond)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                                 \
        }                                                                                 \
    } while (0)

namespace {

RaftState MakeLeader(std::size_t log_len, std::size_t command_bytes = 1) {
    RaftState s;
    s.self_id = 0;
    s.role = Role::kLeader;
    s.current_term = 2;
    s.known_cluster_size = 3;
    for (std::size_t i = 0; i < log_len; ++i) s.log.append(2, std::string(command_bytes, 'x'));
    return s;
}

Event Ack(bool success, LogIndex match_index) {
    AppendEntriesResponse resp;
    resp.term = 2;
    resp.success = success;
    resp.match_index = match_index;
    return Received<AppendEntriesResponse>{resp};
}

std::vector<const AppendEntriesRequest*> AppendsTo(const std::vector<Outgoing>& msgs, NodeId peer) {
    std::vector<const AppendEntriesRequest*> out;
    for (const auto& m : msgs) {
        if (m.to != peer && m.to != kBroadcast) continue;
        if (const auto* a = std::get_if<AppendEntriesRequest>(&m.message)) out.push_back(a);
    }
    return out;
}

// --- build_append_entries: the batch boundaries -----------------------------

void test_batch_stops_at_the_entry_cap() {
    RaftState s = MakeLeader(65);
    s.max_batch_entries = 64;
    const auto req = build_append_entries(s, 1);
    CHECK(req.prev_log_index == 0);
    CHECK(req.entries.size() == 64);
    s.log.truncate_from(65);  // exactly 64 left: all of them
    CHECK(build_append_entries(s, 1).entries.size() == 64);
    CHECK(build_append_entries(s, 60).entries.size() == 5);  // 60..64
}

void test_batch_stops_at_the_byte_cap() {
    RaftState s = MakeLeader(10, /*command_bytes=*/100);
    s.max_batch_bytes = 300;  // exactly three commands
    const auto req = build_append_entries(s, 2);
    CHECK(req.prev_log_index == 1);
    CHECK(req.prev_log_term == 2);
    CHECK(req.entries.size() == 3);
    s.max_batch_bytes = 299;  // one byte short of three
    CHECK(build_append_entries(s, 2).entries.size() == 2);
}

void test_one_entry_over_the_byte_cap_still_goes_alone() {
    RaftState s = MakeLeader(3, /*command_bytes=*/1000);
    s.max_batch_bytes = 10;
    const auto req = build_append_entries(s, 2);
    CHECK(req.entries.size() == 1);  // never an empty batch while entries remain
    CHECK(req.prev_log_index == 1);
}

void test_next_past_the_end_is_a_heartbeat() {
    RaftState s = MakeLeader(4);
    s.commit_index = 3;
    const auto req = build_append_entries(s, 5);
    CHECK(req.entries.empty());
    CHECK(req.prev_log_index == 4);
    CHECK(req.prev_log_term == 2);
    CHECK(req.leader_commit == 3);
    CHECK(req.term == 2 && req.leader_id == 0);
}

// --- one request in flight per peer ------------------------------------------

void test_propose_sends_only_to_peers_without_a_request_in_flight() {
    RaftState s = MakeLeader(4);
    s.next_index[1] = 5;  // caught up, idle
    s.match_index[1] = 4;
    s.next_index[2] = 5;  // caught up, but a request is outstanding
    s.match_index[2] = 3;
    s.in_flight.insert(2);
    const ProposeResult r = propose(s, "new");
    CHECK(r.accepted && r.index == 5);
    const auto to1 = AppendsTo(r.to_send.messages, 1);
    CHECK(to1.size() == 1);
    if (to1.size() == 1) {
        CHECK(to1[0]->prev_log_index == 4);
        CHECK(to1[0]->entries.size() == 1);
        CHECK(to1[0]->entries[0].command == "new");
    }
    CHECK(AppendsTo(r.to_send.messages, 2).empty());
    CHECK(s.in_flight.count(1) == 1);  // now 1 has one outstanding too
    CHECK(s.in_flight.count(2) == 1);
}

void test_answer_sends_everything_proposed_meanwhile_in_one_batch() {
    RaftState s = MakeLeader(4);
    s.next_index[1] = 5;
    s.match_index[1] = 4;
    s.next_index[2] = 5;
    s.match_index[2] = 4;
    (void)propose(s, "e5");  // goes to both; both now in flight
    for (int i = 6; i <= 9; ++i) {
        const ProposeResult r = propose(s, "e" + std::to_string(i));
        CHECK(r.to_send.messages.empty());  // both peers busy: nothing sent
    }
    const HandleResult r = handle(s, 1, Ack(true, 5), 3);  // peer 1 answers e5
    const auto to1 = AppendsTo(r.messages, 1);
    CHECK(to1.size() == 1);
    if (to1.size() == 1) {
        CHECK(to1[0]->prev_log_index == 5);
        CHECK(to1[0]->entries.size() == 4);  // e6..e9 in one request
        CHECK(to1[0]->entries.back().command == "e9");
    }
    CHECK(s.in_flight.count(1) == 1);
}

void test_answer_with_nothing_left_clears_in_flight() {
    RaftState s = MakeLeader(4);
    s.next_index[1] = 5;
    s.match_index[1] = 4;
    s.next_index[2] = 5;
    s.match_index[2] = 4;
    (void)propose(s, "e5");
    const HandleResult r = handle(s, 1, Ack(true, 5), 3);
    CHECK(AppendsTo(r.messages, 1).empty());
    CHECK(s.in_flight.count(1) == 0);
    // ...so the next proposal goes out at once.
    const ProposeResult p = propose(s, "e6");
    CHECK(AppendsTo(p.to_send.messages, 1).size() == 1);
}

void test_stale_ack_does_not_clear_in_flight() {
    RaftState s = MakeLeader(6);
    s.next_index[1] = 5;
    s.match_index[1] = 4;
    s.next_index[2] = 7;
    s.match_index[2] = 6;
    s.in_flight.insert(1);
    const HandleResult r = handle(s, 1, Ack(true, 3), 3);  // late reply to an old request
    CHECK(AppendsTo(r.messages, 1).empty());
    CHECK(s.in_flight.count(1) == 1);
}

// M3c follow-up. An ack that advances match_index but stops short of the end
// of the request in flight answers some earlier request (a broadcast entry
// sent right after the election, or a heartbeat resend). The request in
// flight is still outstanding, so nothing is sent. Before the fix this sent
// a batch from match+1 that overlapped the one in flight; from then on two
// requests stayed in flight, every older ack started another overlapping
// one, and group_commit_test sent 2.3-3.7x the entries needed in about one
// run in three (docs/phase5/throughput.md).
void test_partial_ack_does_not_resend_the_batch_in_flight() {
    RaftState s = MakeLeader(10);
    s.next_index[1] = 1;
    s.match_index[1] = 0;
    s.next_index[2] = 11;
    s.match_index[2] = 10;
    s.in_flight.insert(2);
    const ProposeResult p = propose(s, "e11");  // to 1: entries 1..11
    CHECK(AppendsTo(p.to_send.messages, 1).size() == 1);
    CHECK(s.in_flight.count(1) == 1);
    (void)propose(s, "e12");  // waits for 1's answer

    HandleResult r = handle(s, 1, Ack(true, 5), 3);  // an earlier request's answer
    CHECK(AppendsTo(r.messages, 1).empty());
    CHECK(s.in_flight.count(1) == 1);
    CHECK(s.match_index[1] == 5);  // the ack still counts toward commit

    r = handle(s, 1, Ack(true, 11), 3);  // the answer to 1..11
    const auto to1 = AppendsTo(r.messages, 1);
    CHECK(to1.size() == 1);
    if (to1.size() == 1) {
        CHECK(to1[0]->prev_log_index == 11);
        CHECK(to1[0]->entries.size() == 1);  // just e12
    }
    CHECK(s.in_flight.count(1) == 1);
}

void test_failure_still_resends_while_a_request_is_in_flight() {
    RaftState s = MakeLeader(10);
    s.next_index[1] = 6;
    s.match_index[1] = 0;
    s.next_index[2] = 11;
    s.match_index[2] = 10;
    s.in_flight.insert(2);
    (void)propose(s, "e11");  // to 1: entries 6..11
    const HandleResult r = handle(s, 1, Ack(false, 0), 3);
    const auto to1 = AppendsTo(r.messages, 1);
    CHECK(to1.size() == 1);
    if (to1.size() == 1) CHECK(to1[0]->prev_log_index == 4);  // backtracked to 5
    CHECK(s.in_flight.count(1) == 1);
}

void test_new_leader_starts_with_nothing_in_flight() {
    FakeCluster cluster(3, /*seed=*/71);
    cluster.node(0).in_flight.insert(1);  // left over from some earlier term
    cluster.inject(0, 0, ElectionTimeout{});
    cluster.drain_random();
    CHECK(cluster.node(0).role == Role::kLeader);
    CHECK(cluster.node(0).in_flight.empty());
}

// --- whole clusters: reordering, loss, heartbeats -----------------------------

void Heartbeats(FakeCluster& cluster, NodeId leader) {
    const RaftState& L = cluster.node(leader);
    for (NodeId peer = 0; peer < cluster.node_count(); ++peer) {
        if (peer == leader) continue;
        const auto it = L.next_index.find(peer);
        const LogIndex next = it == L.next_index.end() ? L.log.last_index() + 1 : it->second;
        cluster.inject(peer, leader, Received<AppendEntriesRequest>{build_append_entries(L, next)});
    }
}

// FakeCluster delivers in random order (it reorders freely) and here also
// drops messages. Proposals arrive in bursts, between partial deliveries.
// Heartbeats, as RaftNode sends them, recover what was lost. In the end
// every log matches the leader's, and everything is committed.
void test_random_runs_with_loss_converge() {
    int converged = 0;
    constexpr int kSeeds = 200;
    for (int seed = 1; seed <= kSeeds; ++seed) {
        FakeCluster cluster(5, static_cast<std::uint64_t>(seed));
        std::mt19937_64 rng(static_cast<std::uint64_t>(seed) * 7919);
        cluster.inject(0, 0, ElectionTimeout{});
        cluster.drain_random();
        if (cluster.node(0).role != Role::kLeader) continue;
        for (NodeId n = 0; n < 5; ++n) cluster.node(n).max_batch_entries = 1 + rng() % 8;
        int proposed = 0;
        for (int round = 0; round < 30; ++round) {
            const int burst = static_cast<int>(rng() % 5);
            for (int i = 0; i < burst; ++i) {
                cluster.propose(0, "s" + std::to_string(seed) + "-" + std::to_string(proposed++));
            }
            const int ticks = static_cast<int>(rng() % 12);
            for (int t = 0; t < ticks && cluster.tick_random(); ++t) {
            }
            if (rng() % 4 == 0) cluster.drop_one([](const InFlight&) { return true; });
            if (rng() % 3 == 0) Heartbeats(cluster, 0);
        }
        // Loss stops; a few heartbeat rounds finish the job.
        for (int i = 0; i < 4; ++i) {
            cluster.drain_random(100000);
            Heartbeats(cluster, 0);
        }
        cluster.drain_random(100000);
        Heartbeats(cluster, 0);  // carries the final commit index
        cluster.drain_random(100000);

        bool ok = cluster.node(0).role == Role::kLeader &&
                  cluster.node(0).log.last_index() == static_cast<LogIndex>(proposed);
        for (NodeId n = 1; n < 5; ++n) {
            ok = ok && logs_equal(cluster.node(0), cluster.node(n)) &&
                 cluster.node(n).commit_index == cluster.node(0).log.last_index();
        }
        ok = ok && cluster.node(0).commit_index == cluster.node(0).log.last_index();
        if (!ok) std::fprintf(stderr, "seed %d did not converge\n", seed);
        CHECK(ok);
        if (ok) ++converged;
    }
    std::printf("random runs: %d of %d converged\n", converged, kSeeds);
}

}  // namespace

int main() {
    test_batch_stops_at_the_entry_cap();
    test_batch_stops_at_the_byte_cap();
    test_one_entry_over_the_byte_cap_still_goes_alone();
    test_next_past_the_end_is_a_heartbeat();
    test_propose_sends_only_to_peers_without_a_request_in_flight();
    test_answer_sends_everything_proposed_meanwhile_in_one_batch();
    test_answer_with_nothing_left_clears_in_flight();
    test_stale_ack_does_not_clear_in_flight();
    test_partial_ack_does_not_resend_the_batch_in_flight();
    test_failure_still_resends_while_a_request_is_in_flight();
    test_new_leader_starts_with_nothing_in_flight();
    test_random_runs_with_loss_converge();
    if (g_failures == 0) {
        std::printf("batching_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "batching_test: %d check(s) failed\n", g_failures);
    return 1;
}
