// How many AppendEntries does one commit cost? (docs/phase3/append-storm.md)
//
//   append_storm [threads=8] [scratch dir=append_storm_scratch] [seconds=3]
//
// Three RaftNodes in this process (ports 44500-44502). N threads write through
// the leader with ProposePutAndWait for a few seconds. A drop filter that drops
// nothing counts the AppendEntries the leader sends and the responses it gets.
// Prints commits, commit latency p50/p99, and AppendEntries per commit.
#include "raft/raft_node.h"
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <vector>
#include <algorithm>
using namespace std::chrono;
int main(int argc, char** argv) {
    const int threads = argc > 1 ? std::atoi(argv[1]) : 8;
    const std::string dir = argc > 2 ? argv[2] : "append_storm_scratch";
    const int secs = argc > 3 ? std::atoi(argv[3]) : 3;
    if (std::system(("rm -rf " + dir + " && mkdir -p " + dir).c_str()) != 0) return 2;
    std::atomic<long> ae_out{0}, resp_ok{0}, resp_fail{0};
    std::unique_ptr<raft::RaftNode> n[3];
    for (int i = 0; i < 3; ++i) {
        raft::RaftNodeConfig c;
        c.self_id = i; c.listen_port = 44500 + i;
        for (int j = 0; j < 3; ++j) if (j != i) c.peers[j] = raft::PeerAddress{"127.0.0.1", 44500 + j};
        const std::string p = dir + "/n" + std::to_string(i);
        c.state_path = p + ".state"; c.log_path = p + ".log"; c.kv_data_dir = p + ".kv";
        c.election_timer_seed = 7 + i;
        n[i] = std::make_unique<raft::RaftNode>(c);
        n[i]->Start();
    }
    raft::RaftNode* leader = nullptr;
    for (int k = 0; k < 500 && !leader; ++k) { for (auto& x : n) if (x->CurrentRole() == raft::Role::kLeader) leader = x.get(); std::this_thread::sleep_for(milliseconds(20)); }
    if (!leader) { std::puts("no leader"); return 2; }
    leader->ProposePutAndWait(1, 1, "w", "w", raft::Duration(2000));
    leader->SetDropFilter([&](raft::NodeId, const raft::Message& m, bool outgoing) {
        if (outgoing) { if (auto* a = std::get_if<raft::AppendEntriesRequest>(&m)) { (void)a; ++ae_out; } }
        else if (auto* r = std::get_if<raft::AppendEntriesResponse>(&m)) { (r->success ? resp_ok : resp_fail)++; }
        return false;
    });
    std::vector<std::vector<long>> lat(threads);
    std::vector<std::thread> ws;
    const auto end = steady_clock::now() + seconds(secs);
    for (int t = 0; t < threads; ++t) ws.emplace_back([&, t] {
        std::uint64_t seq = 0;
        while (steady_clock::now() < end) {
            ++seq;
            const auto a = steady_clock::now();
            const auto r = leader->ProposePutAndWait(100 + t, seq, "k" + std::to_string(seq % 100), "v", raft::Duration(2000));
            if (r.committed) lat[t].push_back(duration_cast<microseconds>(steady_clock::now() - a).count());
        }
    });
    for (auto& w : ws) w.join();
    std::vector<long> all; for (auto& v : lat) all.insert(all.end(), v.begin(), v.end());
    std::sort(all.begin(), all.end());
    std::printf("threads=%d commits=%zu p50=%ldus p99=%ldus append_entries=%ld per_commit=%.1f resp_ok=%ld resp_fail=%ld\n", threads, all.size(),
        all.empty() ? 0 : all[all.size() / 2], all.empty() ? 0 : all[all.size() * 99 / 100], ae_out.load(), all.empty() ? 0.0 : double(ae_out.load()) / double(all.size()), resp_ok.load(), resp_fail.load());
    std::fflush(stdout);
    for (auto& x : n) x->Stop();
    return 0;
}
