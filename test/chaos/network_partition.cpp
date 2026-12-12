// Chaos test, in process (Step 7): a 5-node Raft group under network faults,
// crash-restarts and clock skew, with clients recording a history that the
// linearizability checker then judges.
//
//   network_partition <seed> <duration_s> <out_dir> [--no-skew]
//
// Faults (chosen by the seeded nemesis, one at a time, each held 0.5-3 s and
// then healed):
//   partition       random 3|2 split, no traffic across, both directions
//   isolate-leader  the current leader cut off from everyone
//   one-way         node A's messages to node B are dropped, B->A flows
//   lossy           every node drops 25% of its messages, at random
//   crash-restart   a node's Raft + client server are stopped and rebuilt
//                   from their files on disk 0.3-2 s later
// Clock skew (unless --no-skew): each node's timers run at a fixed rate drawn
// from [0.6, 1.6] times real time (RaftNodeConfig::clock_rate).
//
// Network faults use RaftNode's drop filter (fault injection inside the
// process, no root and no iptables). Messages are dropped, never delayed or
// reordered: TCP keeps each connection in order, and this harness has no
// delaying proxy. That is a stated gap, see docs/chaos.md.
//
// The seed fixes the fault schedule and every client's choice of operations.
// It does NOT fix thread interleavings, so two runs with one seed see the
// same faults at roughly the same times, not identical histories.
//
// Output in <out_dir>: history.txt (checker input), nemesis.log (what was
// done when), summary.txt. Exit: 0 linearizable, 1 NOT linearizable,
// 2 setup failure, 3 no verdict (checker budget, or too few definite ops).

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "history.h"
#include "linearizability.h"
#include "net/line_client.h"
#include "raft/client_server.h"
#include "raft/raft_node.h"
#include "sharding/raft_group_client.h"

namespace {

using namespace std::chrono_literals;
namespace fs = std::filesystem;

constexpr int kNodes = 5;
constexpr int kClients = 4;
constexpr int kKeys = 40;
constexpr int kRaftBase = 39000;
constexpr int kClientBase = 39010;

class Nemesis;

struct Node {
    raft::RaftNodeConfig config;
    std::map<raft::NodeId, raft::PeerAddress> client_peers;
    int client_port = 0;
    std::unique_ptr<raft::RaftNode> raft;
    std::unique_ptr<raft::ClientServer> server;

    bool Up() {
        raft = std::make_unique<raft::RaftNode>(config);
        if (!raft->Start()) return false;
        server = std::make_unique<raft::ClientServer>(client_port, raft.get(), client_peers);
        return server->Start();
    }
    void Down() {
        if (server) server->Stop();
        if (raft) raft->Stop();
        server.reset();
        raft.reset();
    }
};

// Thread-safe, seeded coin for the lossy fault (called from transport threads).
class Coin {
public:
    explicit Coin(std::uint64_t seed) : rng_(seed) {}
    bool Flip(double p) {
        std::lock_guard<std::mutex> lock(mu_);
        return std::uniform_real_distribution<double>(0, 1)(rng_) < p;
    }

private:
    std::mutex mu_;
    std::mt19937_64 rng_;
};

class Cluster {
public:
    Cluster(const std::string& dir, std::mt19937_64& rng, bool skew, std::ostream& log) : log_(log) {
        for (int i = 0; i < kNodes; ++i) {
            Node& n = nodes_[i];
            n.client_port = kClientBase + i;
            raft::RaftNodeConfig& c = n.config;
            c.self_id = static_cast<raft::NodeId>(i);
            c.listen_port = kRaftBase + i;
            const std::string base = dir + "/n" + std::to_string(i);
            c.state_path = base + ".state";
            c.log_path = base + ".log";
            c.kv_data_dir = base + ".kv";
            c.election_timeout_min = raft::Duration(300);
            c.election_timeout_max = raft::Duration(600);
            c.heartbeat_interval = raft::Duration(50);
            c.election_timer_seed = rng();
            c.clock_rate = skew ? std::uniform_real_distribution<double>(0.6, 1.6)(rng) : 1.0;
            for (int j = 0; j < kNodes; ++j) {
                if (j == i) continue;
                c.peers[static_cast<raft::NodeId>(j)] = raft::PeerAddress{"127.0.0.1", kRaftBase + j};
                n.client_peers[static_cast<raft::NodeId>(j)] = raft::PeerAddress{"127.0.0.1", kClientBase + j};
            }
            log_ << "node " << i << " clock_rate " << c.clock_rate << "\n";
        }
    }

    bool StartAll() {
        for (auto& n : nodes_) {
            if (!n.Up()) return false;
        }
        return true;
    }
    void StopAll() {
        for (auto& n : nodes_) n.Down();
    }

    std::vector<sharding::Endpoint> Endpoints() const {
        std::vector<sharding::Endpoint> out;
        for (int i = 0; i < kNodes; ++i) out.push_back({"127.0.0.1", kClientBase + i});
        return out;
    }

    int Leader() {
        std::lock_guard<std::mutex> lock(mu_);
        for (int i = 0; i < kNodes; ++i) {
            if (nodes_[i].raft && nodes_[i].raft->CurrentRole() == raft::Role::kLeader) return i;
        }
        return -1;
    }

    // blocked[i] = peers node i neither sends to nor accepts from.
    void Partition(const std::vector<std::set<raft::NodeId>>& blocked) {
        std::lock_guard<std::mutex> lock(mu_);
        for (int i = 0; i < kNodes; ++i) {
            if (nodes_[i].raft) nodes_[i].raft->SetBlockedPeers(blocked[i]);
        }
    }
    void OneWay(int from, int to) {
        std::lock_guard<std::mutex> lock(mu_);
        if (!nodes_[from].raft) return;
        nodes_[from].raft->SetDropFilter([to](raft::NodeId peer, const raft::Message&, bool outgoing) {
            return outgoing && peer == static_cast<raft::NodeId>(to);
        });
    }
    void Lossy(Coin* coin, double p) {
        std::lock_guard<std::mutex> lock(mu_);
        for (auto& n : nodes_) {
            if (n.raft) n.raft->SetDropFilter([coin, p](raft::NodeId, const raft::Message&, bool) {
                return coin->Flip(p);
            });
        }
    }
    void Heal() {
        std::lock_guard<std::mutex> lock(mu_);
        for (auto& n : nodes_) {
            if (n.raft) n.raft->SetDropFilter(nullptr);
        }
    }
    void Crash(int i) {
        std::lock_guard<std::mutex> lock(mu_);
        nodes_[i].Down();
    }
    bool Restart(int i) {
        std::lock_guard<std::mutex> lock(mu_);
        return nodes_[i].Up();
    }

private:
    std::ostream& log_;
    std::mutex mu_;
    Node nodes_[kNodes];
};

double Seconds(std::chrono::steady_clock::time_point t0) {
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 4) {
        std::fprintf(stderr, "usage: network_partition <seed> <duration_s> <out_dir> [--no-skew]\n");
        return 2;
    }
    const std::uint64_t seed = std::strtoull(argv[1], nullptr, 10);
    const int duration_s = std::atoi(argv[2]);
    const std::string out_dir = argv[3];
    const bool skew = !(argc > 4 && std::string(argv[4]) == "--no-skew");

    std::error_code ec;
    fs::create_directories(out_dir, ec);
    const std::string data_dir = out_dir + "/data";
    fs::remove_all(data_dir, ec);
    fs::create_directories(data_dir, ec);
    std::ofstream nemesis_log(out_dir + "/nemesis.log");
    nemesis_log << "seed " << seed << " duration_s " << duration_s << " skew " << skew << "\n";

    std::mt19937_64 rng(seed);
    Cluster cluster(data_dir, rng, skew, nemesis_log);
    if (!cluster.StartAll()) {
        std::fprintf(stderr, "network_partition: cluster failed to start (ports %d-%d busy?)\n", kRaftBase,
                     kClientBase + kNodes - 1);
        return 2;
    }

    const auto t0 = std::chrono::steady_clock::now();
    chaos::History history;
    std::atomic<bool> stop{false};
    std::atomic<long> ok_ops{0}, failed_ops{0};

    std::vector<std::thread> clients;
    for (int c = 0; c < kClients; ++c) {
        const std::uint64_t client_seed = rng();
        clients.emplace_back([&, c, client_seed] {
            std::mt19937_64 crng(client_seed);
            sharding::RaftGroupClientOptions options;
            options.attempt_timeout_ms = 2500;
            options.overall_timeout_ms = 4000;
            sharding::RaftGroupClient client(cluster.Endpoints(), options);
            for (int n = 0; !stop.load(); ++n) {
                const std::string key = "k" + std::to_string(crng() % kKeys);
                const int dice = static_cast<int>(crng() % 10);
                if (dice < 5) {
                    const auto r = history.Get(client, c, key);
                    (r.status == sharding::RaftGroupClient::Status::kOk ||
                             r.status == sharding::RaftGroupClient::Status::kNotFound
                         ? ok_ops
                         : failed_ops)++;
                } else if (dice < 9) {
                    history.Put(client, c, key, "c" + std::to_string(c) + "-" + std::to_string(n));
                } else {
                    history.Delete(client, c, key);
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(5 + crng() % 20));
            }
        });
    }

    // Nemesis.
    Coin coin(rng());
    const char* kFaults[] = {"partition", "isolate-leader", "one-way", "lossy", "crash-restart"};
    int faults = 0;
    while (Seconds(t0) < duration_s) {
        std::this_thread::sleep_for(std::chrono::milliseconds(500 + rng() % 1500));  // calm period
        if (Seconds(t0) >= duration_s) break;
        const int which = static_cast<int>(rng() % 5);
        const auto hold = std::chrono::milliseconds(500 + rng() % 2500);
        char line[200];
        std::snprintf(line, sizeof line, "%8.3f %s", Seconds(t0), kFaults[which]);
        std::string detail = line;
        if (which == 0) {
            std::vector<int> order = {0, 1, 2, 3, 4};
            std::shuffle(order.begin(), order.end(), rng);
            std::vector<std::set<raft::NodeId>> blocked(kNodes);
            for (int a = 0; a < kNodes; ++a) {
                for (int b = 0; b < kNodes; ++b) {
                    const bool a_small = std::find(order.begin(), order.begin() + 2, a) != order.begin() + 2;
                    const bool b_small = std::find(order.begin(), order.begin() + 2, b) != order.begin() + 2;
                    if (a != b && a_small != b_small) blocked[a].insert(static_cast<raft::NodeId>(b));
                }
            }
            cluster.Partition(blocked);
            detail += " minority {" + std::to_string(order[0]) + "," + std::to_string(order[1]) + "}";
        } else if (which == 1) {
            const int leader = cluster.Leader();
            if (leader >= 0) {
                std::vector<std::set<raft::NodeId>> blocked(kNodes);
                for (int a = 0; a < kNodes; ++a) {
                    if (a == leader) continue;
                    blocked[leader].insert(static_cast<raft::NodeId>(a));
                    blocked[a].insert(static_cast<raft::NodeId>(leader));
                }
                cluster.Partition(blocked);
            }
            detail += " leader " + std::to_string(leader);
        } else if (which == 2) {
            const int from = static_cast<int>(rng() % kNodes);
            const int to = (from + 1 + static_cast<int>(rng() % (kNodes - 1))) % kNodes;
            cluster.OneWay(from, to);
            detail += " " + std::to_string(from) + "->" + std::to_string(to) + " dropped";
        } else if (which == 3) {
            cluster.Lossy(&coin, 0.25);
            detail += " p=0.25";
        } else {
            const int victim = static_cast<int>(rng() % kNodes);
            cluster.Crash(victim);
            detail += " node " + std::to_string(victim);
            nemesis_log << detail << " (hold " << hold.count() << " ms)\n" << std::flush;
            std::this_thread::sleep_for(hold);
            if (!cluster.Restart(victim)) {
                nemesis_log << Seconds(t0) << " restart of node " << victim << " FAILED\n";
                std::fprintf(stderr, "network_partition: restart of node %d failed\n", victim);
                stop = true;
                for (auto& t : clients) t.join();
                cluster.StopAll();
                return 2;
            }
            ++faults;
            continue;
        }
        nemesis_log << detail << " (hold " << hold.count() << " ms)\n" << std::flush;
        std::this_thread::sleep_for(hold);
        cluster.Heal();
        ++faults;
    }

    cluster.Heal();
    nemesis_log << Seconds(t0) << " healed; final reads\n";
    stop = true;
    for (auto& t : clients) t.join();

    // Final reads of every key, after healing, so late effects are observed.
    {
        sharding::RaftGroupClient reader(cluster.Endpoints());
        for (int k = 0; k < kKeys; ++k) history.Get(reader, 99, "k" + std::to_string(k));
    }
    cluster.StopAll();

    const auto ops = history.Ops();
    std::size_t ambiguous = 0;
    for (const auto& op : ops) ambiguous += op.outcome == lin::Outcome::kAmbiguous ? 1 : 0;
    char header[300];
    std::snprintf(header, sizeof header, "# network_partition seed %llu duration %d skew %d faults %d\n",
                  static_cast<unsigned long long>(seed), duration_s, skew ? 1 : 0, faults);
    history.WriteTo(out_dir + "/history.txt", header);

    const lin::Verdict v = lin::Check(ops);
    const bool inconclusive = v.linearizable && chaos::TooFewDefinite(ops.size(), ambiguous);
    const char* verdict = v.unknown        ? "UNKNOWN (search budget exhausted)"
                          : !v.linearizable ? "NOT LINEARIZABLE"
                          : inconclusive    ? "INCONCLUSIVE (too few definite operations)"
                                            : "linearizable";
    std::ofstream summary(out_dir + "/summary.txt");
    char text[400];
    std::snprintf(text, sizeof text,
                  "network_partition seed=%llu duration=%ds skew=%d faults=%d ops=%zu ambiguous=%zu -> %s\n",
                  static_cast<unsigned long long>(seed), duration_s, skew ? 1 : 0, faults, ops.size(), ambiguous,
                  verdict);
    summary << text;
    if (!v.linearizable) summary << v.explanation;
    std::fputs(text, stdout);
    if (!v.linearizable && !v.unknown) std::fputs(v.explanation.c_str(), stdout);
    fs::remove_all(data_dir, ec);
    if (v.unknown || inconclusive) return 3;
    return v.linearizable ? 0 : 1;
}
