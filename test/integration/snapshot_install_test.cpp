// Phase 5 (M5): InstallSnapshot.
//
// A follower that was down while the others compacted their logs can only
// catch up from a snapshot. Three nodes (threshold 50, keep 20, 4 KiB
// chunks, so a snapshot is many chunks):
//
//   1. C is stopped; 2,000 writes; C restarts. C installs a snapshot,
//      converges, and later serves every write as leader.
//   2. The transfer to C stops after k chunks (C drops chunk k onward),
//      then C restarts mid-transfer, for several k up to the last chunk.
//      C must start over and converge.
//   3. The leader stops in the middle of a transfer. The new leader sends
//      its own snapshot and C converges.
//   4. C never answers a request that carries entries, so no rejection
//      reaches the leader; the leader must still start a transfer.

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

constexpr int kNodes = 3;
constexpr int kBasePort = 46520;
constexpr int kC = 2;  // the node that falls behind
const std::string kPrefix = "snapshot_install_scratch";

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
    cfg.election_timer_seed = 600 + id;
    cfg.snapshot_threshold_entries = 50;
    cfg.snapshot_keep_entries = 20;
    cfg.snapshot_chunk_bytes = 4096;
    return cfg;
}

void RemoveAll() {
    std::error_code ec;
    for (int id = 0; id < kNodes; ++id) {
        fs::remove(PathFor(id, ".state"), ec);
        fs::remove(PathFor(id, ".log"), ec);
        fs::remove(PathFor(id, ".log.tmp"), ec);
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

using Nodes = std::vector<std::unique_ptr<raft::RaftNode>>;

std::optional<int> WaitForLeader(Nodes& nodes) {
    std::optional<int> found;
    WaitUntil(
        [&] {
            for (int i = 0; i < kNodes; ++i) {
                if (nodes[i] && nodes[i]->CurrentRole() == raft::Role::kLeader) {
                    found = i;
                    return true;
                }
            }
            return false;
        },
        5000ms);
    return found;
}

void Start(Nodes& nodes, int id) {
    nodes[id] = std::make_unique<raft::RaftNode>(MakeConfig(id));
    CHECK(nodes[id]->Start());
}

void Stop(Nodes& nodes, int id) {
    if (!nodes[id]) return;
    nodes[id]->Stop();
    nodes[id].reset();
}

// Stops C, then waits for a leader among the other two: the writes that
// follow must happen while C is down, so C falls behind the compacted logs.
std::optional<int> LeaderWithCDown(Nodes& nodes) {
    Stop(nodes, kC);
    const auto l = WaitForLeader(nodes);
    CHECK(l.has_value() && *l != kC);
    return l;
}

std::string Key(int i) { return "key" + std::to_string(i); }
// Values big enough that a snapshot is tens of 4 KiB chunks.
std::string Value(int round, int i) { return "r" + std::to_string(round) + "-" + std::string(100, 'v') + std::to_string(i); }

int Write(raft::RaftNode& leader, int round, int count) {
    std::atomic<int> committed{0};
    std::vector<std::thread> pool;
    constexpr int kThreads = 8;
    for (int t = 0; t < kThreads; ++t) {
        pool.emplace_back([&, t] {
            raft::SequenceNum seq = 0;
            for (int i = t; i < count; i += kThreads) {
                const raft::ClientId client = static_cast<raft::ClientId>(1000 * (round + 1) + t);
                if (leader.ProposePutAndWait(client, ++seq, Key(i), Value(round, i), raft::Duration(5000)).committed) {
                    ++committed;
                }
            }
        });
    }
    for (auto& th : pool) th.join();
    return committed.load();
}

// Keys whose local value (no Raft read) is not this round's yet.
int LocalMissing(raft::RaftNode& node, int round, int count) {
    int missing = 0;
    for (int i = 0; i < count; ++i) {
        std::string v;
        if (!node.Get(Key(i), &v) || v != Value(round, i)) ++missing;
    }
    return missing;
}

bool Converges(raft::RaftNode& node, int round, int count) {
    return WaitUntil([&] { return LocalMissing(node, round, count) == 0; }, 15000ms);
}

std::uint64_t Installs(raft::RaftNode& n) { return n.Counters().snapshots_installed.load(); }

void test_lagging_follower_installs_a_snapshot() {
    RemoveAll();
    Nodes nodes(kNodes);
    for (int id = 0; id < kNodes; ++id) Start(nodes, id);
    CHECK(WaitForLeader(nodes).has_value());
    const auto l = LeaderWithCDown(nodes);
    if (!l) return;
    constexpr int kWrites = 2000;
    CHECK(Write(*nodes[*l], 0, kWrites) == kWrites);
    Start(nodes, kC);
    const bool converged = Converges(*nodes[kC], 0, kWrites);
    std::printf("lagging follower: converged %d; installs %llu, chunks received %llu, leader chunks sent %llu\n",
                converged, static_cast<unsigned long long>(Installs(*nodes[kC])),
                static_cast<unsigned long long>(nodes[kC]->Counters().snapshot_chunks_received.load()),
                static_cast<unsigned long long>(nodes[*l]->Counters().snapshot_chunks_sent.load()));
    CHECK(converged);
    CHECK(Installs(*nodes[kC]) >= 1);
    CHECK(nodes[kC]->Counters().snapshot_chunks_received.load() >= 10);  // many chunks, not one

    // New writes reach C through the log after the snapshot.
    CHECK(Write(*nodes[*l], 1, 300) == 300);
    CHECK(Converges(*nodes[kC], 1, 300));

    // C serves every write as leader: stop leaders until C is elected.
    bool c_led = false;
    for (int attempt = 0; attempt < 12 && !c_led; ++attempt) {
        const auto cur = WaitForLeader(nodes);
        if (!cur) break;
        if (*cur == kC) {
            c_led = true;
            break;
        }
        Stop(nodes, *cur);
        std::this_thread::sleep_for(400ms);
        if (const auto next = WaitForLeader(nodes); next && *next == kC) c_led = true;
        Start(nodes, *cur);
    }
    CHECK(c_led);
    if (c_led) {
        int missing = 0;
        for (int i = 0; i < kWrites; ++i) {
            const auto r = nodes[kC]->GetFromLeader(Key(i), raft::Duration(3000));
            const std::string want = i < 300 ? Value(1, i) : Value(0, i);
            if (r.status != raft::RaftNode::ReadStatus::kFound || r.value != want) ++missing;
        }
        std::printf("C as leader: %d of %d reads wrong\n", missing, kWrites);
        CHECK(missing == 0);
    }
    for (int id = 0; id < kNodes; ++id) Stop(nodes, id);
    RemoveAll();
}

// C drops every chunk numbered `k` or later, so the transfer stalls with
// exactly k chunks staged; then C restarts without the filter.
void run_transfer_cut_after(std::uint64_t k, std::uint64_t* chunks_total) {
    RemoveAll();
    Nodes nodes(kNodes);
    for (int id = 0; id < kNodes; ++id) Start(nodes, id);
    CHECK(WaitForLeader(nodes).has_value());
    const auto l = LeaderWithCDown(nodes);
    if (!l) return;
    constexpr int kWrites = 1000;
    CHECK(Write(*nodes[*l], 0, kWrites) == kWrites);

    Start(nodes, kC);
    nodes[kC]->SetDropFilter([k](raft::NodeId, const raft::Message& m, bool outgoing) {
        const auto* req = std::get_if<raft::InstallSnapshotRequest>(&m);
        return !outgoing && req != nullptr && req->seq >= k;
    });
    const bool staged = WaitUntil(
        [&] { return nodes[kC]->Counters().snapshot_chunks_received.load() >= k; }, 10000ms);
    CHECK(staged);
    std::this_thread::sleep_for(100ms);
    CHECK(Installs(*nodes[kC]) == 0);  // the last chunk never arrived
    Stop(nodes, kC);
    Start(nodes, kC);
    const bool converged = Converges(*nodes[kC], 0, kWrites);
    const auto received = nodes[kC]->Counters().snapshot_chunks_received.load();
    std::printf("cut after %llu chunk(s): converged %d after restart; %llu chunk(s) received after restart\n",
                static_cast<unsigned long long>(k), converged, static_cast<unsigned long long>(received));
    CHECK(converged);
    CHECK(Installs(*nodes[kC]) >= 1);
    if (chunks_total != nullptr) *chunks_total = received;
    for (int id = 0; id < kNodes; ++id) Stop(nodes, id);
    RemoveAll();
}

void test_follower_restarts_mid_transfer() {
    std::uint64_t total = 0;
    run_transfer_cut_after(1, &total);  // also learns how many chunks a transfer is
    CHECK(total >= 4);
    if (total < 4) return;
    for (const std::uint64_t k : {total / 4, total / 2, total - 1}) run_transfer_cut_after(k, nullptr);
}

void test_leader_stops_mid_transfer() {
    RemoveAll();
    Nodes nodes(kNodes);
    for (int id = 0; id < kNodes; ++id) Start(nodes, id);
    CHECK(WaitForLeader(nodes).has_value());
    const auto l = LeaderWithCDown(nodes);
    if (!l) return;
    constexpr int kWrites = 1000;
    CHECK(Write(*nodes[*l], 0, kWrites) == kWrites);
    Start(nodes, kC);
    nodes[kC]->SetDropFilter([](raft::NodeId, const raft::Message& m, bool outgoing) {
        const auto* req = std::get_if<raft::InstallSnapshotRequest>(&m);
        return !outgoing && req != nullptr && req->seq >= 3;
    });
    CHECK(WaitUntil([&] { return nodes[kC]->Counters().snapshot_chunks_received.load() >= 3; }, 10000ms));
    const int old_leader = *l;
    Stop(nodes, old_leader);
    nodes[kC]->SetDropFilter({});
    // The other follower becomes leader (C cannot win: its log is behind)
    // and sends its own snapshot.
    const auto l2 = WaitForLeader(nodes);
    CHECK(l2.has_value() && *l2 != old_leader);
    const bool converged = Converges(*nodes[kC], 0, kWrites);
    std::printf("leader stopped mid-transfer: new leader %d, C converged %d, installs %llu\n", l2 ? *l2 : -1,
                converged, static_cast<unsigned long long>(Installs(*nodes[kC])));
    CHECK(converged);
    CHECK(Installs(*nodes[kC]) >= 1);
    for (int id = 0; id < kNodes; ++id) Stop(nodes, id);
    RemoveAll();
}

// No rejection ever reaches the leader: C drops every AppendEntries that
// carries entries, so the leader's request to C stays "in flight" and, once
// C's next entry is compacted away, its heartbeats to C go at index 0 and
// always succeed. Only the leader's per-heartbeat-round check can then
// notice that C needs a snapshot.
void test_transfer_starts_without_a_rejection() {
    RemoveAll();
    Nodes nodes(kNodes);
    for (int id = 0; id < kNodes; ++id) Start(nodes, id);
    CHECK(WaitForLeader(nodes).has_value());
    const auto l = LeaderWithCDown(nodes);
    if (!l) return;
    Start(nodes, kC);
    nodes[kC]->SetDropFilter([](raft::NodeId, const raft::Message& m, bool outgoing) {
        const auto* ae = std::get_if<raft::AppendEntriesRequest>(&m);
        return !outgoing && ae != nullptr && !ae->entries.empty();
    });
    std::this_thread::sleep_for(300ms);  // C is known to the leader and caught up (empty log)
    constexpr int kWrites = 500;
    CHECK(Write(*nodes[*l], 0, kWrites) == kWrites);
    const bool installed = WaitUntil([&] { return Installs(*nodes[kC]) >= 1; }, 10000ms);
    std::printf("no rejection: C installed a snapshot %d (installs %llu, rejections at leader %llu)\n", installed,
                static_cast<unsigned long long>(Installs(*nodes[kC])),
                static_cast<unsigned long long>(nodes[*l]->Counters().append_entries_rejected.load()));
    CHECK(installed);
    for (int id = 0; id < kNodes; ++id) Stop(nodes, id);
    RemoveAll();
}

}  // namespace

int main() {
    ::setenv("KV_FSYNC_MODE", "plain", 1);
    test_lagging_follower_installs_a_snapshot();
    test_follower_restarts_mid_transfer();
    test_leader_stops_mid_transfer();
    test_transfer_starts_without_a_rejection();
    if (g_failures == 0) {
        std::printf("snapshot_install_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "snapshot_install_test: %d check(s) failed\n", g_failures);
    return 1;
}
