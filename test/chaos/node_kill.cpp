// Chaos test with real processes (Step 7): a 5-node Raft group of
// kv_metadata_server processes (the ordinary ClientServer, any key) under
// SIGKILL crashes and SIGSTOP pauses, with clients recording a history that
// the linearizability checker then judges.
//
//   node_kill <seed> <duration_s> <out_dir> <bin_dir>
//
// Faults (seeded nemesis, one at a time, held 0.5-3 s, then undone):
//   kill-minority   SIGKILL 1 or 2 nodes (a majority of 5 stays up), restart
//   kill-majority   SIGKILL 3 nodes: no majority. Writes must time out, never
//                   be acknowledged; the checker catches any that were.
//   pause           SIGSTOP 1 or 2 nodes (a frozen process: its peers see
//                   silence, it later wakes up with stale beliefs), SIGCONT
//
// A SIGKILLed node loses everything not yet fsync'd. Raft's term, vote and
// log are fsync'd before any reply that depends on them, so this is the test
// of that rule with real crashes (the KV state is rebuilt by replaying the
// log on restart).
//
// The seed fixes the fault schedule and the clients' choice of operations,
// not thread or process interleavings.
//
// Output in <out_dir>: history.txt, nemesis.log, summary.txt, logs/.
// Exit: 0 linearizable, 1 NOT linearizable, 2 setup failure, 3 no verdict
// (checker budget, or too few definite operations: chaos::TooFewDefinite).

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "history.h"
#include "linearizability.h"
#include "process_harness.h"
#include "sharding/raft_group_client.h"

namespace {

namespace fs = std::filesystem;
constexpr int kNodes = 5;
constexpr int kClients = 4;
constexpr int kKeys = 40;
constexpr int kRaftBase = 40000;
constexpr int kClientBase = 40010;

double Seconds(std::chrono::steady_clock::time_point t0) {
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
}

std::string Addr(int port) { return "127.0.0.1:" + std::to_string(port); }

}  // namespace

int main(int argc, char** argv) {
    if (argc < 5) {
        std::fprintf(stderr, "usage: node_kill <seed> <duration_s> <out_dir> <bin_dir>\n");
        return 2;
    }
    const std::uint64_t seed = std::strtoull(argv[1], nullptr, 10);
    const int duration_s = std::atoi(argv[2]);
    const std::string out_dir = argv[3];
    const std::string bin = std::string(argv[4]) + "/kv_metadata_server";

    for (int i = 0; i < kNodes; ++i) {
        if (!harness::PortIsFree(kRaftBase + i) || !harness::PortIsFree(kClientBase + i)) {
            std::fprintf(stderr, "node_kill: port %d or %d busy (leaked servers? pkill kv_metadata_server)\n",
                         kRaftBase + i, kClientBase + i);
            return 2;
        }
    }
    std::error_code ec;
    fs::create_directories(out_dir + "/logs", ec);
    const std::string data_dir = out_dir + "/data";
    fs::remove_all(data_dir, ec);
    fs::create_directories(data_dir, ec);
    std::ofstream nemesis_log(out_dir + "/nemesis.log");
    nemesis_log << "seed " << seed << " duration_s " << duration_s << "\n";

    std::string spec;
    for (int i = 0; i < kNodes; ++i) {
        if (i) spec += ",";
        spec += std::to_string(i) + "=" + Addr(kRaftBase + i) + "/" + Addr(kClientBase + i);
    }
    std::vector<std::unique_ptr<harness::Process>> procs;
    for (int i = 0; i < kNodes; ++i) {
        procs.push_back(std::make_unique<harness::Process>(
            "node" + std::to_string(i), bin,
            std::vector<std::string>{"--id", std::to_string(i), "--cluster", spec, "--data-dir", data_dir},
            out_dir + "/logs/node" + std::to_string(i) + ".log"));
        if (!procs.back()->Start()) {
            std::fprintf(stderr, "node_kill: could not start %s\n", bin.c_str());
            return 2;
        }
    }
    std::vector<sharding::Endpoint> endpoints;
    for (int i = 0; i < kNodes; ++i) endpoints.push_back({"127.0.0.1", kClientBase + i});
    {
        // Freshly spawned processes: wait (up to 30 s) for an elected leader.
        sharding::RaftGroupClient probe(endpoints);
        std::string detail;
        const bool up = harness::WaitUntil(
            [&] {
                const auto r = probe.Put("warmup", "w");
                detail = r.detail;
                return r.status == sharding::RaftGroupClient::Status::kOk;
            },
            std::chrono::milliseconds(30000), std::chrono::milliseconds(200));
        if (!up) {
            std::fprintf(stderr, "node_kill: group never accepted a write: %s\n", detail.c_str());
            return 2;
        }
    }

    std::mt19937_64 rng(seed);
    const auto t0 = std::chrono::steady_clock::now();
    chaos::History history;
    std::atomic<bool> stop{false};

    std::vector<std::thread> clients;
    for (int c = 0; c < kClients; ++c) {
        const std::uint64_t client_seed = rng();
        clients.emplace_back([&, c, client_seed] {
            std::mt19937_64 crng(client_seed);
            sharding::RaftGroupClientOptions options;
            options.attempt_timeout_ms = 2500;
            options.overall_timeout_ms = 4000;
            sharding::RaftGroupClient client(endpoints, options);
            for (int n = 0; !stop.load(); ++n) {
                const std::string key = "k" + std::to_string(crng() % kKeys);
                const int dice = static_cast<int>(crng() % 10);
                if (dice < 5) {
                    history.Get(client, c, key);
                } else if (dice < 9) {
                    history.Put(client, c, key, "c" + std::to_string(c) + "-" + std::to_string(n));
                } else {
                    history.Delete(client, c, key);
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(5 + crng() % 20));
            }
        });
    }

    const char* kFaults[] = {"kill-minority", "kill-majority", "pause"};
    int faults = 0;
    bool setup_failed = false;
    while (Seconds(t0) < duration_s && !setup_failed) {
        std::this_thread::sleep_for(std::chrono::milliseconds(500 + rng() % 1500));
        if (Seconds(t0) >= duration_s) break;
        // kill-majority is rarer: most of the time there should be progress.
        const int roll = static_cast<int>(rng() % 10);
        const int which = roll < 5 ? 0 : (roll < 7 ? 1 : 2);
        const int count = which == 1 ? 3 : 1 + static_cast<int>(rng() % 2);
        std::vector<int> order = {0, 1, 2, 3, 4};
        std::shuffle(order.begin(), order.end(), rng);
        const std::vector<int> victims(order.begin(), order.begin() + count);
        const auto hold = std::chrono::milliseconds(500 + rng() % 2500);

        std::string names;
        for (int v : victims) names += " " + std::to_string(v);
        char line[160];
        std::snprintf(line, sizeof line, "%8.3f %s nodes%s (hold %lld ms)\n", Seconds(t0), kFaults[which],
                      names.c_str(), static_cast<long long>(hold.count()));
        nemesis_log << line << std::flush;

        for (int v : victims) {
            if (which == 2) {
                procs[v]->Pause();
            } else {
                procs[v]->Kill();
            }
        }
        std::this_thread::sleep_for(hold);
        for (int v : victims) {
            if (which == 2) {
                procs[v]->Resume();
            } else if (!procs[v]->Start()) {
                nemesis_log << "restart of node " << v << " FAILED\n";
                setup_failed = true;
            }
        }
        ++faults;
    }
    nemesis_log << Seconds(t0) << " faults over; final reads\n";
    stop = true;
    for (auto& t : clients) t.join();
    if (setup_failed) {
        std::fprintf(stderr, "node_kill: a node failed to restart, see %s/nemesis.log\n", out_dir.c_str());
        return 2;
    }
    {
        sharding::RaftGroupClient reader(endpoints);
        for (int k = 0; k < kKeys; ++k) history.Get(reader, 99, "k" + std::to_string(k));
    }
    for (auto& p : procs) p->Terminate(5000);

    const auto ops = history.Ops();
    std::size_t ambiguous = 0;
    for (const auto& op : ops) ambiguous += op.outcome == lin::Outcome::kAmbiguous ? 1 : 0;
    char header[200];
    std::snprintf(header, sizeof header, "# node_kill seed %llu duration %d faults %d\n",
                  static_cast<unsigned long long>(seed), duration_s, faults);
    history.WriteTo(out_dir + "/history.txt", header);

    const lin::Verdict v = lin::Check(ops);
    const bool inconclusive = v.linearizable && chaos::TooFewDefinite(ops.size(), ambiguous);
    const char* verdict = v.unknown        ? "UNKNOWN (search budget exhausted)"
                          : !v.linearizable ? "NOT LINEARIZABLE"
                          : inconclusive    ? "INCONCLUSIVE (too few definite operations)"
                                            : "linearizable";
    char text[300];
    std::snprintf(text, sizeof text, "node_kill seed=%llu duration=%ds faults=%d ops=%zu ambiguous=%zu -> %s\n",
                  static_cast<unsigned long long>(seed), duration_s, faults, ops.size(), ambiguous, verdict);
    std::ofstream(out_dir + "/summary.txt") << text << (v.linearizable ? "" : v.explanation);
    std::fputs(text, stdout);
    if (!v.linearizable && !v.unknown) std::fputs(v.explanation.c_str(), stdout);
    fs::remove_all(data_dir, ec);
    if (v.unknown || inconclusive) return 3;
    return v.linearizable ? 0 : 1;
}
