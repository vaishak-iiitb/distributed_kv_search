// When does a leader answer an AppendEntriesResponse with another
// AppendEntries? (docs/phase3/append-storm.md)
//
// A success ack used to trigger a resend of the entry at next_index whenever
// the follower was not caught up, including for stale and duplicate acks.
// Every request yields one response, and every such response yielded another
// request, so under continuous writes the number of messages circulating per
// follower only grew. Measured with 3 in-process nodes: one writer, about 23
// round trips per follower per commit; 8 writers, commit latency collapsed
// (test/repro/append_storm.cpp).
//
// The rule now: a success ack causes a send only if it advanced match_index.
// Match advances at most once per index, so these sends are bounded by the
// log length. Catch-up after a rejection works as before (a failure backs
// next_index off and retries), and a lost ack is still covered by the next
// heartbeat.

#include <cstdio>
#include <string>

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

constexpr std::size_t kCluster3 = 3;

RaftState MakeLeader(std::size_t log_len) {
    RaftState s;
    s.self_id = 0;
    s.role = Role::kLeader;
    s.current_term = 1;
    for (std::size_t i = 0; i < log_len; ++i) s.log.append(1, "l" + std::to_string(i + 1));
    return s;
}

Event Ack(bool success, LogIndex match_index) {
    AppendEntriesResponse resp;
    resp.term = 1;
    resp.success = success;
    resp.match_index = match_index;
    return Received<AppendEntriesResponse>{resp};
}

// The AppendEntries a result sends to `peer`, as (prev_log_index, entry count)
// pairs.
std::vector<std::pair<LogIndex, std::size_t>> AppendsTo(const HandleResult& r, NodeId peer) {
    std::vector<std::pair<LogIndex, std::size_t>> out;
    for (const auto& m : r.messages) {
        if (m.to != peer && m.to != kBroadcast) continue;
        if (const auto* a = std::get_if<AppendEntriesRequest>(&m.message)) {
            out.emplace_back(a->prev_log_index, a->entries.size());
        }
    }
    return out;
}

// Entries 5 and 6 are in flight to follower 1, which has acked up to 4.
RaftState InFlight() {
    RaftState s = MakeLeader(6);
    s.next_index[1] = 5;
    s.match_index[1] = 4;
    s.next_index[2] = 7;
    s.match_index[2] = 6;
    s.commit_index = 4;
    return s;
}

void test_stale_success_ack_sends_nothing() {
    RaftState s = InFlight();
    const HandleResult r = handle(s, 1, Ack(true, 2), kCluster3);  // a late ack for index 2
    CHECK(AppendsTo(r, 1).empty());
    CHECK(s.match_index[1] == 4);
    CHECK(s.next_index[1] == 5);
}

void test_duplicate_success_ack_sends_nothing() {
    RaftState s = InFlight();
    const HandleResult r = handle(s, 1, Ack(true, 4), kCluster3);  // match is already 4
    CHECK(AppendsTo(r, 1).empty());
}

void test_advancing_ack_sends_the_next_entries() {
    // A follower catching up (after a rejection) must keep being fed: an ack
    // that advances match sends from next. Since M3c that is one request
    // with every entry from next to the end (here 4, 5 and 6), up to the
    // batch caps.
    RaftState s = MakeLeader(6);
    s.next_index[1] = 3;
    s.match_index[1] = 2;
    s.next_index[2] = 7;
    s.match_index[2] = 6;
    const HandleResult r = handle(s, 1, Ack(true, 3), kCluster3);
    CHECK(s.match_index[1] == 3);
    CHECK(s.next_index[1] == 4);
    const auto sent = AppendsTo(r, 1);
    CHECK(sent.size() == 1);
    if (sent.size() == 1) {
        CHECK(sent[0].first == 3);   // prev_log_index
        CHECK(sent[0].second == 3);  // entries 4, 5, 6
    }
}

void test_advancing_ack_with_batch_of_one_sends_the_next_entry() {
    // The pre-M3c behaviour, with the batch cap at one entry.
    RaftState s = MakeLeader(6);
    s.max_batch_entries = 1;
    s.next_index[1] = 3;
    s.match_index[1] = 2;
    s.next_index[2] = 7;
    s.match_index[2] = 6;
    const HandleResult r = handle(s, 1, Ack(true, 3), kCluster3);
    const auto sent = AppendsTo(r, 1);
    CHECK(sent.size() == 1);
    if (sent.size() == 1) {
        CHECK(sent[0].first == 3);   // prev_log_index
        CHECK(sent[0].second == 1);  // entry 4
    }
}

void test_advancing_ack_to_the_end_sends_nothing() {
    RaftState s = InFlight();
    const HandleResult r = handle(s, 1, Ack(true, 6), kCluster3);
    CHECK(s.match_index[1] == 6);
    CHECK(AppendsTo(r, 1).empty());
}

void test_failure_still_backs_off_and_retries() {
    RaftState s = MakeLeader(6);
    s.next_index[1] = 5;
    s.match_index[1] = 0;
    s.next_index[2] = 7;
    s.match_index[2] = 6;
    const HandleResult r = handle(s, 1, Ack(false, 0), kCluster3);
    CHECK(s.next_index[1] == 4);
    const auto sent = AppendsTo(r, 1);
    CHECK(sent.size() == 1);
    if (sent.size() == 1) CHECK(sent[0].first == 3);
}

// A chain of N stale acks while entries stay in flight: before the fix every
// one of them produced another AppendEntries.
void test_stale_acks_do_not_multiply() {
    RaftState s = InFlight();
    std::size_t sends = 0;
    for (int i = 0; i < 100; ++i) sends += AppendsTo(handle(s, 1, Ack(true, 1 + i % 4), kCluster3), 1).size();
    CHECK(sends == 0);
}

}  // namespace

int main() {
    test_stale_success_ack_sends_nothing();
    test_duplicate_success_ack_sends_nothing();
    test_advancing_ack_sends_the_next_entries();
    test_advancing_ack_with_batch_of_one_sends_the_next_entry();
    test_advancing_ack_to_the_end_sends_nothing();
    test_failure_still_backs_off_and_retries();
    test_stale_acks_do_not_multiply();
    if (g_failures == 0) {
        std::printf("ack_resend_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "ack_resend_test: %d check(s) failed\n", g_failures);
    return 1;
}
