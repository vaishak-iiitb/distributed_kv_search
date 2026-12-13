// Phase 5 (M3b): group commit on the leader.
//
// Before M3b every proposal wrote its entry and fsync'd it while holding the
// node mutex, so N concurrent proposals cost N fsyncs, one after another,
// and nothing else (acks, heartbeats, reads) could run during each fsync.
// Now a proposal writes its entry under the mutex and fsyncs outside it;
// one fsync covers every entry written before it started, so concurrent
// proposals share fsyncs.
//
// Checks (all with a 2 ms fsync delay, KV_TEST_FSYNC_DELAY_US: a slow disk):
//   1. Single-node group, 16 threads x 100 ProposePutAndWait: all commit,
//      and the node did fewer than half as many fsyncs as proposals (before
//      M3b: one per proposal). Nothing else paces the proposals here, so
//      this isolates the sharing itself.
//   2. 3-node group, same load: all commit, and the leader also did fewer
//      than half as many fsyncs as proposals. Before M3c this was 0.99:
//      every proposal sent its own one-entry AppendEntries, followers
//      fsync'd each one before acking, and commits came one per follower
//      fsync, so the leader's fsyncs hardly overlapped. With batching
//      (M3c) followers take many entries per fsync (docs/phase5/throughput.md).
//   3. Every write is on every node, and still there after all nodes
//      restart (nothing acknowledged was lost by deferring the fsync).

#include <stdlib.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <thread>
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

int kNodes = 3;  // set per test case
int kBasePort = 46300;
constexpr int kThreads = 16;
constexpr int kPerThread = 100;
const std::string kPrefix = "group_commit_scratch";

std::string PathFor(int id, const char* ext) { return kPrefix + "_n" + std::to_string(id) + ext; }

raft::RaftNodeConfig MakeConfig(int id) {
    raft::RaftNodeConfig cfg;
    cfg.self_id = static_cast<raft::NodeId>(id);
    cfg.listen_port = kBasePort + id;
    for (int peer = 0; peer < kNodes; ++peer) {
        if (peer != id) cfg.peers[static_cast<raft::NodeId>(peer)] = {"127.0.0.1", kBasePort + peer};
    }
    cfg.state_path = PathFor(id, ".state");
    cfg.log_path = PathFor(id, ".log");
    cfg.kv_data_dir = PathFor(id, ".kv");
    cfg.election_timeout_min = raft::Duration(150);
    cfg.election_timeout_max = raft::Duration(300);
    cfg.heartbeat_interval = raft::Duration(40);
    cfg.election_timer_seed = 900 + id;
    return cfg;
}

void RemoveAll() {
    std::error_code ec;
    for (int id = 0; id < kNodes; ++id) {
        fs::remove(PathFor(id, ".state"), ec);
        fs::remove(PathFor(id, ".log"), ec);
        fs::remove_all(PathFor(id, ".kv"), ec);
    }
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

std::optional<int> WaitForLeader(std::vector<std::unique_ptr<raft::RaftNode>>& nodes) {
    std::optional<int> found;
    WaitUntil(
        [&] {
            for (int i = 0; i < kNodes; ++i) {
                if (nodes[i]->CurrentRole() == raft::Role::kLeader) {
                    found = i;
                    return true;
                }
            }
            return false;
        },
        3000ms);
    return found;
}

std::string Key(int t, int i) { return "t" + std::to_string(t) + "k" + std::to_string(i); }

void StartAll(std::vector<std::unique_ptr<raft::RaftNode>>& nodes) {
    nodes.clear();
    for (int id = 0; id < kNodes; ++id) {
        nodes.push_back(std::make_unique<raft::RaftNode>(MakeConfig(id)));
        CHECK(nodes.back()->Start());
    }
}

void run_concurrent_proposals() {
    RemoveAll();
    std::vector<std::unique_ptr<raft::RaftNode>> nodes;
    StartAll(nodes);
    const auto leader = WaitForLeader(nodes);
    CHECK(leader.has_value());
    if (!leader) return;
    raft::RaftNode& L = *nodes[*leader];

    const auto fsyncs_before = L.Counters().fsyncs.load();
    const auto proposals_before = L.Counters().proposals.load();
    const auto rejected_before = L.Counters().append_entries_rejected.load();
    const auto sent_before = L.Counters().append_entries_sent.load();
    const auto entries_before = L.Counters().entries_sent.load();

    std::atomic<int> committed{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < kPerThread; ++i) {
                const auto w = L.ProposePutAndWait(100 + t, i + 1, Key(t, i), "v" + std::to_string(i),
                                                   raft::Duration(5000));
                if (w.committed) ++committed;
            }
        });
    }
    for (auto& th : threads) th.join();

    const auto fsyncs = L.Counters().fsyncs.load() - fsyncs_before;
    const auto proposals = L.Counters().proposals.load() - proposals_before;
    std::printf("committed %d of %d; leader proposals %llu, leader fsyncs %llu (%.2f per proposal); "
                "AppendEntries rejected %llu, sent %llu with %llu entries\n",
                committed.load(), kThreads * kPerThread, static_cast<unsigned long long>(proposals),
                static_cast<unsigned long long>(fsyncs),
                proposals ? static_cast<double>(fsyncs) / static_cast<double>(proposals) : 0.0,
                static_cast<unsigned long long>(L.Counters().append_entries_rejected.load() - rejected_before),
                static_cast<unsigned long long>(L.Counters().append_entries_sent.load() - sent_before),
                static_cast<unsigned long long>(L.Counters().entries_sent.load() - entries_before));
    CHECK(committed.load() == kThreads * kPerThread);
    CHECK(proposals >= static_cast<std::uint64_t>(kThreads * kPerThread));
    CHECK(fsyncs * 2 < proposals);
    // Each follower needs every entry once. Heartbeats resending the batch in
    // flight, and acks of earlier requests starting overlapping batches, sent
    // 1.5-5.8x that before the M3c follow-up (docs/phase5/throughput.md);
    // since, 1.00x. The margin covers a few resends after a lost message.
    const auto entries_sent = L.Counters().entries_sent.load() - entries_before;
    if (nodes.size() > 1) CHECK(entries_sent * 2 < 3 * (nodes.size() - 1) * proposals);

    // Every write on every node. Followers learn of commits from the
    // leader's next AppendEntries, so wait for ALL keys, not one: the last
    // key of one thread is not necessarily the highest log index.
    const auto count_missing = [&](int id) {
        int missing = 0;
        for (int t = 0; t < kThreads; ++t) {
            for (int i = 0; i < kPerThread; ++i) {
                std::string v;
                if (!nodes[id]->Get(Key(t, i), &v) || v != "v" + std::to_string(i)) ++missing;
            }
        }
        return missing;
    };
    for (int id = 0; id < kNodes; ++id) {
        const bool all_there = WaitUntil([&] { return count_missing(id) == 0; }, 5000ms);
        if (!all_there) std::printf("node %d still misses %d writes after 5 s\n", id, count_missing(id));
        CHECK(all_there);
    }

    // Restart everything; the data must still be there and readable.
    for (auto& n : nodes) n->Stop();
    StartAll(nodes);
    const auto leader2 = WaitForLeader(nodes);
    CHECK(leader2.has_value());
    if (leader2) {
        int missing = 0;
        for (int t = 0; t < kThreads; ++t) {
            for (int i = 0; i < kPerThread; i += 7) {
                const auto r = nodes[*leader2]->GetFromLeader(Key(t, i), raft::Duration(3000));
                if (r.status != raft::RaftNode::ReadStatus::kFound || r.value != "v" + std::to_string(i)) {
                    ++missing;
                }
            }
        }
        CHECK(missing == 0);
    }
    for (auto& n : nodes) n->Stop();
    nodes.clear();
    RemoveAll();
}

void test_single_node_shares_fsyncs() {
    kNodes = 1;
    kBasePort = 46303;
    run_concurrent_proposals();
}

void test_three_nodes_share_fsyncs() {
    kNodes = 3;
    kBasePort = 46300;
    run_concurrent_proposals();
}

}  // namespace

int main() {
    // Every Raft fsync in this process takes 2 ms longer: a slow disk.
    // Group commit is about fsyncs that overlap, and this machine's fsync
    // is too fast for them to overlap reliably (docs/phase5/throughput.md).
    // Must be set before the first fsync: persistence.cpp reads it once.
    ::setenv("KV_TEST_FSYNC_DELAY_US", "2000", 1);
    // Plain fsync, not F_FULLFSYNC (M4): with three nodes sharing one drive,
    // each F_FULLFSYNC flushes the whole drive cache and the nodes queue
    // behind each other, which paces commits by the drive, not by this
    // code. The 3-node ratio then sat at 0.50-0.52 and failed 6 of 20 runs.
    // The 2 ms delay above is the slow disk this test models, on every
    // machine alike.
    ::setenv("KV_FSYNC_MODE", "plain", 1);
    test_single_node_shares_fsyncs();
    test_three_nodes_share_fsyncs();
    if (g_failures == 0) {
        std::printf("group_commit_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "group_commit_test: %d check(s) failed\n", g_failures);
    return 1;
}
