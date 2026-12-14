// Phase 5 (M5) evidence: what a restart costs as the number of writes grows.
//
//   restart_bench write   <dir> <n>   one node writes keys 0..n-1, then stops
//   restart_bench restart <dir>       starts the node from <dir>, waits until a
//                                     read through the leader succeeds, and
//                                     prints "restart_ms=<ms> entries_applied=<k>"
//   restart_bench latency <dir> <n>   writes n keys from 8 clients and prints
//                                     per-write latency percentiles (ms)
//
// Snapshot settings come only from KV_SNAPSHOT_THRESHOLD / KV_SNAPSHOT_KEEP
// (and the defaults), so this file builds unchanged against a tree from
// before M5, which has neither: scripts/bench_restart.sh runs it on both.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "raft/raft_node.h"

namespace {

using Clock = std::chrono::steady_clock;

raft::RaftNodeConfig Config(const std::string& dir) {
    raft::RaftNodeConfig c;
    c.self_id = 0;
    c.listen_port = 46600;
    c.state_path = dir + "/node.state";
    c.log_path = dir + "/node.log";
    c.kv_data_dir = dir + "/node.kv";
    c.election_timeout_min = raft::Duration(150);
    c.election_timeout_max = raft::Duration(300);
    c.heartbeat_interval = raft::Duration(50);
    c.election_timer_seed = 1;
    return c;
}

bool WaitLeader(raft::RaftNode& n) {
    const auto deadline = Clock::now() + std::chrono::seconds(30);
    while (Clock::now() < deadline) {
        if (n.CurrentRole() == raft::Role::kLeader) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return false;
}

std::string Key(long i) { return "key" + std::to_string(i); }
std::string Value(long i) { return std::string(100, 'v') + std::to_string(i); }

// Writes [0, n) from `threads` clients; collects latencies if asked.
long Write(raft::RaftNode& n, long count, int threads, std::vector<double>* latencies_ms) {
    std::atomic<long> committed{0};
    std::mutex mu;
    std::vector<std::thread> pool;
    for (int t = 0; t < threads; ++t) {
        pool.emplace_back([&, t] {
            std::vector<double> mine;
            raft::SequenceNum seq = 0;
            for (long i = t; i < count; i += threads) {
                const auto start = Clock::now();
                if (n.ProposePutAndWait(1 + t, ++seq, Key(i), Value(i), raft::Duration(10000)).committed) ++committed;
                mine.push_back(std::chrono::duration<double, std::milli>(Clock::now() - start).count());
            }
            if (latencies_ms != nullptr) {
                std::lock_guard<std::mutex> lock(mu);
                latencies_ms->insert(latencies_ms->end(), mine.begin(), mine.end());
            }
        });
    }
    for (auto& th : pool) th.join();
    return committed.load();
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 3) {
        std::fprintf(stderr, "usage: restart_bench write|restart|latency <dir> [n]\n");
        return 2;
    }
    const std::string mode = argv[1];
    const std::string dir = argv[2];
    raft::RaftNode node(Config(dir));
    if (mode == "restart") {
        const auto start = Clock::now();
        if (!node.Start() || !WaitLeader(node)) return 1;
        const auto r = node.GetFromLeader(Key(0), raft::Duration(30000));
        const double ms = std::chrono::duration<double, std::milli>(Clock::now() - start).count();
        if (r.status != raft::RaftNode::ReadStatus::kFound) return 1;
        std::printf("restart_ms=%.1f entries_applied=%llu\n", ms,
                    static_cast<unsigned long long>(node.Counters().entries_applied.load()));
        node.Stop();
        return 0;
    }
    if (argc < 4) return 2;
    const long n = std::atol(argv[3]);
    if (!node.Start() || !WaitLeader(node)) return 1;
    std::vector<double> lat;
    const long done = Write(node, n, mode == "latency" ? 8 : 16, mode == "latency" ? &lat : nullptr);
    node.Stop();
    if (done != n) {
        std::fprintf(stderr, "only %ld of %ld writes committed\n", done, n);
        return 1;
    }
    if (mode == "latency") {
        std::sort(lat.begin(), lat.end());
        const auto pct = [&](double p) { return lat[static_cast<std::size_t>(p * (lat.size() - 1))]; };
        std::printf("p50_ms=%.3f p99_ms=%.3f p999_ms=%.3f max_ms=%.3f\n", pct(0.5), pct(0.99), pct(0.999), lat.back());
    }
    return 0;
}
