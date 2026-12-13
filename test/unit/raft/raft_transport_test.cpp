#include "raft/raft_transport.h"

#include <chrono>
#include <condition_variable>
#include <algorithm>
#include <cstdio>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <thread>
#include <vector>

namespace {

int g_failures = 0;

#define CHECK(cond)                                                          \
    do {                                                                     \
        if (!(cond)) {                                                       \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__,      \
                         __LINE__, #cond);                                   \
            ++g_failures;                                                    \
        }                                                                    \
    } while (0)

// Every test here is genuinely asynchronous — the first time in this
// project delivery doesn't happen synchronously inside the call that
// triggered it. This sink is how a test waits for delivery instead of
// just inspecting state immediately afterward.
class ReceivedSink {
public:
    void OnMessage(raft::NodeId from, const raft::Message& msg) {
        std::lock_guard<std::mutex> lock(mutex_);
        received_.emplace_back(from, msg);
        cv_.notify_all();
    }

    bool WaitForCount(std::size_t count, std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, timeout, [&] { return received_.size() >= count; });
    }

    std::vector<std::pair<raft::NodeId, raft::Message>> Snapshot() {
        std::lock_guard<std::mutex> lock(mutex_);
        return received_;
    }

private:
    std::mutex mutex_;
    std::condition_variable cv_;
    std::vector<std::pair<raft::NodeId, raft::Message>> received_;
};

constexpr auto kTimeout = std::chrono::milliseconds(2000);

void test_basic_send_and_receive() {
    ReceivedSink sink;
    raft::RaftTransport receiver(
        1, 17001, {}, [&](raft::NodeId from, const raft::Message& m) {
            sink.OnMessage(from, m);
        });
    CHECK(receiver.Start());

    raft::RaftTransport sender(0, 17002, {{1, raft::PeerAddress{"127.0.0.1", 17001}}},
                               [](raft::NodeId, const raft::Message&) {});
    CHECK(sender.Start());

    raft::RequestVoteRequest req;
    req.term = 5;
    req.candidate_id = 0;
    req.last_log_index = 3;
    req.last_log_term = 2;
    sender.Send(1, req);

    CHECK(sink.WaitForCount(1, kTimeout));
    const auto received = sink.Snapshot();
    CHECK(received.size() == 1);
    CHECK(received[0].first == 0);  // identified via the handshake
    const auto* got = std::get_if<raft::RequestVoteRequest>(&received[0].second);
    CHECK(got != nullptr);
    if (got) {
        CHECK(got->term == 5);
        CHECK(got->last_log_index == 3);
    }
}

// Five Send() calls to the same peer: all five distinct, uncorrupted
// messages arrive. (Before Phase 5 M3c sends ran on a shared pool and could
// arrive in any order; arrival order is now checked separately, by
// test_sends_to_one_peer_arrive_in_send_order.)
void test_multiple_messages_all_arrive_uncorrupted() {
    ReceivedSink sink;
    raft::RaftTransport receiver(1, 17011, {}, [&](raft::NodeId from, const raft::Message& m) {
        sink.OnMessage(from, m);
    });
    CHECK(receiver.Start());

    raft::RaftTransport sender(0, 17012, {{1, raft::PeerAddress{"127.0.0.1", 17011}}},
                               [](raft::NodeId, const raft::Message&) {});
    CHECK(sender.Start());

    for (raft::Term t = 1; t <= 5; ++t) {
        raft::RequestVoteRequest req;
        req.term = t;
        sender.Send(1, req);
    }

    CHECK(sink.WaitForCount(5, kTimeout));
    const auto received = sink.Snapshot();
    CHECK(received.size() == 5);

    std::set<raft::Term> seen_terms;
    for (const auto& [from, msg] : received) {
        CHECK(from == 0);
        const auto* got = std::get_if<raft::RequestVoteRequest>(&msg);
        CHECK(got != nullptr);  // uncorrupted — decode succeeded and typed correctly
        if (got) seen_terms.insert(got->term);
    }
    // All five distinct terms present, regardless of arrival order.
    CHECK(seen_terms == std::set<raft::Term>({1, 2, 3, 4, 5}));
}

// Unreachable peer: a port nobody is listening on. Must not crash or hang.
void test_send_to_unreachable_peer_does_not_crash() {
    raft::RaftTransport sender(0, 17022, {{1, raft::PeerAddress{"127.0.0.1", 17099}}},
                               [](raft::NodeId, const raft::Message&) {});
    CHECK(sender.Start());

    raft::RequestVoteRequest req;
    req.term = 1;
    sender.Send(1, req);

    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    // Nothing to assert beyond "the process is still here."
}

// A peer id not present in the `peers` map at all.
void test_send_to_unknown_peer_id_does_not_crash() {
    raft::RaftTransport sender(0, 17032, /*peers=*/{}, [](raft::NodeId, const raft::Message&) {});
    CHECK(sender.Start());

    raft::RequestVoteRequest req;
    req.term = 1;
    sender.Send(42, req);

    std::this_thread::sleep_for(std::chrono::milliseconds(200));
}

// Specifically a Response type (no sender id in its own payload — Step
// 2b design notes §5.3/§6) — proves `from` comes from the handshake,
// never from the message content itself.
void test_response_type_identified_via_handshake_not_payload() {
    ReceivedSink sink;
    raft::RaftTransport receiver(1, 17041, {}, [&](raft::NodeId from, const raft::Message& m) {
        sink.OnMessage(from, m);
    });
    CHECK(receiver.Start());

    raft::RaftTransport sender(0, 17042, {{1, raft::PeerAddress{"127.0.0.1", 17041}}},
                               [](raft::NodeId, const raft::Message&) {});
    CHECK(sender.Start());

    raft::RequestVoteResponse resp;
    resp.term = 3;
    resp.vote_granted = true;
    sender.Send(1, resp);

    CHECK(sink.WaitForCount(1, kTimeout));
    CHECK(sink.Snapshot()[0].first == 0);
}

// Each direction is its own independent connection, not one shared
// bidirectional socket.
void test_bidirectional_independent_connections() {
    ReceivedSink sink_a, sink_b;
    raft::RaftTransport node_a(
        0, 17051, {{1, raft::PeerAddress{"127.0.0.1", 17052}}},
        [&](raft::NodeId from, const raft::Message& m) { sink_a.OnMessage(from, m); });
    raft::RaftTransport node_b(
        1, 17052, {{0, raft::PeerAddress{"127.0.0.1", 17051}}},
        [&](raft::NodeId from, const raft::Message& m) { sink_b.OnMessage(from, m); });
    CHECK(node_a.Start());
    CHECK(node_b.Start());

    raft::RequestVoteRequest req_from_a;
    req_from_a.term = 7;
    node_a.Send(1, req_from_a);

    raft::RequestVoteRequest req_from_b;
    req_from_b.term = 8;
    node_b.Send(0, req_from_b);

    CHECK(sink_b.WaitForCount(1, kTimeout));
    CHECK(sink_a.WaitForCount(1, kTimeout));
    CHECK(sink_b.Snapshot()[0].first == 0);
    CHECK(sink_a.Snapshot()[0].first == 1);
}

// Repeated Stop()/destruction with an active connection must not hang —
// the exact failure mode design notes §3.4 walks through.
void test_stop_with_active_connection_does_not_hang() {
    ReceivedSink sink;
    auto receiver = std::make_unique<raft::RaftTransport>(
        1, 17061, std::map<raft::NodeId, raft::PeerAddress>{},
        [&](raft::NodeId from, const raft::Message& m) { sink.OnMessage(from, m); });
    CHECK(receiver->Start());

    raft::RaftTransport sender(0, 17062, {{1, raft::PeerAddress{"127.0.0.1", 17061}}},
                               [](raft::NodeId, const raft::Message&) {});
    CHECK(sender.Start());

    raft::RequestVoteRequest req;
    req.term = 1;
    sender.Send(1, req);
    CHECK(sink.WaitForCount(1, kTimeout));  // connection is now open and idle

    // If Stop() (called via the destructor here) doesn't unblock the
    // inbound read, this line never returns and the test hangs/times
    // out rather than failing cleanly — that itself would be the bug.
    receiver.reset();
}


// Stop() wakes the accept thread through a pipe (net/stoppable_accept.h),
// no longer by closing the listening socket under it. Stop must still be
// prompt, the port must be reusable at once, and a client connecting during
// shutdown must not wedge it. 100 cycles on one port.
void test_start_stop_cycles_are_prompt_and_reuse_the_port() {
    for (int i = 0; i < 100; ++i) {
        raft::RaftTransport t(1, 17071, {}, [](raft::NodeId, const raft::Message&) {});
        CHECK(t.Start());
        if (i % 10 == 0) {
            // A connect racing with Stop(): accepted or refused, never stuck.
            std::thread poke([] {
                raft::RaftTransport client(0, 17072, {{1, raft::PeerAddress{"127.0.0.1", 17071}}},
                                           [](raft::NodeId, const raft::Message&) {});
                raft::RequestVoteRequest req;
                req.term = 1;
                client.Send(1, req);
            });
            poke.join();
        }
        const auto start = std::chrono::steady_clock::now();
        t.Stop();
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::steady_clock::now() - start)
                            .count();
        CHECK(ms < 500);
    }
}

// A node must still be able to send after every peer has connected to it.
// Each inbound connection is a long-lived blocking read. When those reads ran
// on the same 4-thread pool as Send(), a node with 4 or more connected peers
// (every node of a 5-node group) had no thread left for Send() and went
// mute: elections could never finish. Here a hub with 6 peers receives from
// all of them, then must reach each one.
void test_sends_still_flow_after_every_peer_has_connected_in() {
    constexpr int kSpokes = 6;
    constexpr int kHubPort = 17080;
    std::map<raft::NodeId, raft::PeerAddress> hub_peers;
    for (int i = 1; i <= kSpokes; ++i) hub_peers[i] = raft::PeerAddress{"127.0.0.1", kHubPort + i};

    ReceivedSink hub_sink;
    raft::RaftTransport hub(0, kHubPort, hub_peers,
                            [&](raft::NodeId from, const raft::Message& m) { hub_sink.OnMessage(from, m); });
    CHECK(hub.Start());

    std::vector<std::unique_ptr<ReceivedSink>> sinks;
    std::vector<std::unique_ptr<raft::RaftTransport>> spokes;
    for (int i = 1; i <= kSpokes; ++i) {
        sinks.push_back(std::make_unique<ReceivedSink>());
        ReceivedSink* sink = sinks.back().get();
        spokes.push_back(std::make_unique<raft::RaftTransport>(
            i, kHubPort + i, std::map<raft::NodeId, raft::PeerAddress>{{0, {"127.0.0.1", kHubPort}}},
            [sink](raft::NodeId from, const raft::Message& m) { sink->OnMessage(from, m); }));
        CHECK(spokes.back()->Start());
    }

    // Every spoke dials the hub: the hub now holds kSpokes inbound connections.
    for (int i = 1; i <= kSpokes; ++i) {
        raft::RequestVoteRequest req;
        req.term = static_cast<raft::Term>(i);
        req.candidate_id = static_cast<raft::NodeId>(i);
        spokes[i - 1]->Send(0, req);
    }
    CHECK(hub_sink.WaitForCount(kSpokes, kTimeout));

    // Now the hub answers each spoke.
    for (int i = 1; i <= kSpokes; ++i) {
        raft::RequestVoteResponse resp;
        resp.term = static_cast<raft::Term>(i);
        resp.vote_granted = true;
        hub.Send(static_cast<raft::NodeId>(i), resp);
    }
    int reached = 0;
    for (int i = 1; i <= kSpokes; ++i) reached += sinks[i - 1]->WaitForCount(1, kTimeout) ? 1 : 0;
    if (reached != kSpokes) std::fprintf(stderr, "hub reached %d of %d spokes\n", reached, kSpokes);
    CHECK(reached == kSpokes);
}

// Phase 5 (M3c): messages to one peer arrive in the order they were sent.
// Before M3c, sends were tasks on a 4-thread pool, and the thread that took
// the outbound lock first was not necessarily the one with the earliest
// send, so a leader's AppendEntries reached a follower out of order and
// the follower rejected them (docs/phase5/sharding-scaling.md, M2: 1.0-1.8
// rejections per write).
void test_sends_to_one_peer_arrive_in_send_order() {
    constexpr int kMessages = 2000;
    ReceivedSink sink;
    raft::RaftTransport receiver(1, 17111, {}, [&](raft::NodeId from, const raft::Message& m) {
        sink.OnMessage(from, m);
    });
    CHECK(receiver.Start());
    raft::RaftTransport sender(0, 17112, {{1, raft::PeerAddress{"127.0.0.1", 17111}}},
                               [](raft::NodeId, const raft::Message&) {});
    CHECK(sender.Start());

    for (int i = 1; i <= kMessages; ++i) {
        raft::AppendEntriesRequest req;
        req.term = 1;
        req.prev_log_index = static_cast<raft::LogIndex>(i);
        sender.Send(1, req);
    }
    CHECK(sink.WaitForCount(kMessages, std::chrono::milliseconds(10000)));
    const auto received = sink.Snapshot();
    CHECK(received.size() == static_cast<std::size_t>(kMessages));
    int out_of_order = 0;
    raft::LogIndex last = 0;
    for (const auto& [from, msg] : received) {
        const auto* got = std::get_if<raft::AppendEntriesRequest>(&msg);
        CHECK(got != nullptr);
        if (!got) continue;
        if (got->prev_log_index <= last) ++out_of_order;
        last = std::max(last, got->prev_log_index);
    }
    if (out_of_order != 0) {
        std::fprintf(stderr, "%d of %d messages arrived after a later one\n", out_of_order, kMessages);
    }
    CHECK(out_of_order == 0);
}

}  // namespace


int main() {
    test_basic_send_and_receive();
    test_multiple_messages_all_arrive_uncorrupted();
    test_send_to_unreachable_peer_does_not_crash();
    test_send_to_unknown_peer_id_does_not_crash();
    test_response_type_identified_via_handshake_not_payload();
    test_bidirectional_independent_connections();
    test_stop_with_active_connection_does_not_hang();
    test_start_stop_cycles_are_prompt_and_reuse_the_port();
    test_sends_still_flow_after_every_peer_has_connected_in();
    test_sends_to_one_peer_arrive_in_send_order();

    if (g_failures == 0) {
        std::printf("raft_transport_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "raft_transport_test: %d check(s) failed\n", g_failures);
    return 1;
}