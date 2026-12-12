// Unit tests for raft::ReadRounds, the pure ReadIndex bookkeeping (flag B).
// Every rule in raft/read_index.h has a test here; the last test compares
// Confirmed() against a brute-force count on random schedules.

#include "raft/read_index.h"

#include <cstdint>
#include <cstdio>
#include <map>
#include <random>

namespace {

int g_failures = 0;
#define CHECK(cond)                                                                       \
    do {                                                                                  \
        if (!(cond)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                                 \
        }                                                                                 \
    } while (0)

using raft::ReadRounds;

// One node: the leader alone is a majority, so a read is confirmed as soon
// as its round is started.
void test_single_node_confirms_immediately() {
    ReadRounds r;
    const auto target = r.RequestRound();
    CHECK(target == 1);
    CHECK(r.ShouldBroadcast(1, false));
    CHECK(r.StartBroadcast() == 1);
    CHECK(r.Confirmed(1) >= target);
}

// Three nodes: leader + one peer is a majority. Five: leader + two peers.
void test_majority_counts_the_leader_itself() {
    ReadRounds three;
    const auto t3 = three.RequestRound();
    three.StartBroadcast();
    CHECK(three.Confirmed(3) < t3);
    three.OnAck(1, t3);
    CHECK(three.Confirmed(3) >= t3);

    ReadRounds five;
    const auto t5 = five.RequestRound();
    five.StartBroadcast();
    five.OnAck(1, t5);
    CHECK(five.Confirmed(5) < t5);  // leader + 1 = 2 of 5: not a majority
    five.OnAck(2, t5);
    CHECK(five.Confirmed(5) >= t5);  // leader + 2 = 3 of 5
}

// The core safety rule: an ack of an OLDER round cannot confirm a read that
// arrived after that round started. This is exactly the deposed-leader case:
// acks from before the partition must not vouch for reads after it.
void test_old_round_ack_cannot_confirm_newer_read() {
    ReadRounds r;
    const auto first = r.RequestRound();
    r.StartBroadcast();
    r.OnAck(1, first);
    r.OnAck(2, first);
    CHECK(r.Confirmed(3) >= first);

    const auto second = r.RequestRound();  // arrives after round `first` started
    CHECK(second > first);
    CHECK(r.Confirmed(3) < second);
    r.OnAck(1, first);  // late duplicate of the old round
    r.OnAck(2, first);
    CHECK(r.Confirmed(3) < second);

    r.StartBroadcast();
    r.OnAck(2, second);
    CHECK(r.Confirmed(3) >= second);
}

// Acks may arrive out of order; a lower one never lowers what a peer acked.
void test_acks_are_monotonic_per_peer() {
    ReadRounds r;
    for (int i = 0; i < 3; ++i) {
        r.RequestRound();
        r.StartBroadcast();
    }
    r.OnAck(1, 3);
    r.OnAck(1, 2);
    r.OnAck(1, 1);
    CHECK(r.Confirmed(3) == 3);
}

// New term: old acks forgotten, but the counter keeps growing, so a late
// reply from the old term can never satisfy a read of the new term.
void test_reset_forgets_acks_but_not_the_counter() {
    ReadRounds r;
    const auto old_round = r.RequestRound();
    r.StartBroadcast();
    r.OnAck(1, old_round);
    CHECK(r.Confirmed(3) >= old_round);

    r.ResetAcks();
    CHECK(r.Confirmed(3) == 0);
    const auto new_round = r.RequestRound();
    CHECK(new_round > old_round);
    r.StartBroadcast();
    CHECK(r.current_round() == new_round);
    r.OnAck(1, old_round);  // late reply sent in the old term
    CHECK(r.Confirmed(3) < new_round);
}

// Batching: reads arriving while a round is in flight wait for the NEXT
// round, and all of them share it: three reads, two broadcasts.
void test_reads_during_a_round_share_the_next_one() {
    ReadRounds r;
    int broadcasts = 0;

    const auto t1 = r.RequestRound();
    CHECK(r.ShouldBroadcast(3, false));
    r.StartBroadcast();
    ++broadcasts;

    const auto t2 = r.RequestRound();
    const auto t3 = r.RequestRound();
    CHECK(t2 == t1 + 1);
    CHECK(t3 == t2);                   // same batch
    CHECK(!r.ShouldBroadcast(3, false));  // round t1 still in flight

    r.OnAck(1, t1);                      // round t1 confirmed
    CHECK(r.ShouldBroadcast(3, false));
    CHECK(r.StartBroadcast() == t2);
    ++broadcasts;
    CHECK(!r.ShouldBroadcast(3, false));  // nobody waits for a later round

    r.OnAck(2, t2);
    CHECK(r.Confirmed(3) >= t3);
    CHECK(broadcasts == 2);
}

// If a round's acks are lost, `force` (the heartbeat tick) still sends the
// next round, so waiting reads are not stuck forever.
void test_force_sends_a_round_whose_predecessor_was_never_acked() {
    ReadRounds r;
    r.RequestRound();
    r.StartBroadcast();  // never acked
    r.RequestRound();
    CHECK(!r.ShouldBroadcast(3, false));
    CHECK(r.ShouldBroadcast(3, true));
}

// After a new term starts, an unconfirmed round from the OLD term must not
// make the first read of the new term wait for a tick.
void test_first_read_of_a_new_term_is_not_batched_behind_the_old_term() {
    ReadRounds r;
    r.RequestRound();
    r.StartBroadcast();  // old term, never acked
    r.ResetAcks();       // became leader of a new term
    r.RequestRound();
    CHECK(r.ShouldBroadcast(3, false));
}

// Nothing to send when nobody is waiting.
void test_no_broadcast_without_a_waiting_read() {
    ReadRounds r;
    CHECK(!r.ShouldBroadcast(3, false));
    CHECK(!r.ShouldBroadcast(3, true));
}

// Property: on random schedules of reads, broadcasts, acks (in any order,
// with duplicates) and term resets, Confirmed(n) is exactly the largest
// round R such that a majority (leader included) acked >= R in this term.
void test_confirmed_matches_brute_force_on_random_schedules() {
    for (std::size_t n : {1u, 2u, 3u, 4u, 5u, 7u}) {
        for (std::uint32_t seed = 1; seed <= 50; ++seed) {
            std::mt19937 rng(seed * 7919 + static_cast<std::uint32_t>(n));
            ReadRounds r;
            std::map<raft::NodeId, std::uint64_t> model;  // peer -> highest ack this term
            for (int step = 0; step < 300; ++step) {
                switch (rng() % 6) {
                    case 0:
                        r.RequestRound();
                        break;
                    case 1:
                        if (r.ShouldBroadcast(n, rng() % 2 == 0)) r.StartBroadcast();
                        break;
                    case 2:
                    case 3:
                        if (n > 1 && r.current_round() > 0) {
                            const raft::NodeId peer = 1 + rng() % (n - 1);
                            const std::uint64_t round = 1 + rng() % r.current_round();
                            r.OnAck(peer, round);
                            auto& m = model[peer];
                            if (round > m) m = round;
                        }
                        break;
                    case 4:
                        if (rng() % 10 == 0) {
                            r.ResetAcks();
                            model.clear();
                        }
                        break;
                    default:
                        break;
                }
                // Brute force: the largest R with enough peers at >= R.
                const std::size_t needed = n / 2;  // majority - 1 (the leader)
                std::uint64_t expected = 0;
                if (needed == 0) {
                    expected = r.current_round();
                } else {
                    for (std::uint64_t R = r.current_round(); R >= 1; --R) {
                        std::size_t count = 0;
                        for (const auto& [peer, acked] : model) count += acked >= R ? 1 : 0;
                        if (count >= needed) {
                            expected = R;
                            break;
                        }
                    }
                }
                if (r.Confirmed(n) != expected) {
                    std::fprintf(stderr, "n=%zu seed=%u step=%d: Confirmed=%llu expected=%llu\n", n,
                                 seed, step, static_cast<unsigned long long>(r.Confirmed(n)),
                                 static_cast<unsigned long long>(expected));
                    CHECK(false);
                    break;
                }
            }
        }
    }
}

}  // namespace

int main() {
    test_single_node_confirms_immediately();
    test_majority_counts_the_leader_itself();
    test_old_round_ack_cannot_confirm_newer_read();
    test_acks_are_monotonic_per_peer();
    test_reset_forgets_acks_but_not_the_counter();
    test_reads_during_a_round_share_the_next_one();
    test_force_sends_a_round_whose_predecessor_was_never_acked();
    test_first_read_of_a_new_term_is_not_batched_behind_the_old_term();
    test_no_broadcast_without_a_waiting_read();
    test_confirmed_matches_brute_force_on_random_schedules();
    if (g_failures == 0) {
        std::printf("read_index_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "read_index_test: %d check(s) failed\n", g_failures);
    return 1;
}
