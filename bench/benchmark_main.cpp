// Closed-loop benchmark (Step 9).
//
//   kv_bench --config <c> --workload <r100|r50|r0> [--dist uniform|zipf]
//            [--threads 8] [--seconds 10] [--warmup 2] [--keys 10000]
//            [--value-size 100] [--seed 1] [--run 1] --bin <build dir>
//            --work <scratch dir> --csv <file to append to>
//
// Configs:
//   engine           one KVEngine, called directly (no network, no Raft)
//   raft3, raft5     3 / 5 kv_metadata_server processes (one Raft group,
//                    any key), clients use RaftGroupClient over TCP
//   sharded          3 metadata servers + 3 shards x 3 kv_shard_server,
//                    clients use ClientRouter
//   inproc-readindex 3 RaftNodes in this process; GETs call the leader's
//                    GetFromLeader (no-op barrier + ReadIndex round)
//   inproc-local     same group; GETs call the leader's Get (a local read,
//                    NOT linearizable: only here to price ReadIndex)
//
// Workload: r100 = 100% GET, r50 = 50% GET / 50% PUT, r0 = 100% PUT. Keys
// are "key%08d" (11 bytes), values are `value-size` bytes. All keys are
// written once before measuring (so GETs find them). Each of `threads`
// clients runs a closed loop: one request at a time, the next as soon as the
// previous one answers. Operations in the first `warmup` seconds are not
// counted. Latency is measured per operation with steady_clock.
//
// One CSV row per run (header written if the file is new):
//   commit,machine,cpus,build,config,workload,dist,threads,seconds,warmup,
//   keys,value_size,seed,run,ops,errors,ops_per_sec,p50_us,p95_us,p99_us,p999_us,max_us,fsync,
//   fsyncs_per_write,appends_per_write,entries_per_append,rejected_per_write
// The last three (Phase 5, M3a) come from the nodes' STATS counters over the
// measured window, summed over every node on the write path (all replicas),
// divided by the writes proposed. Empty when there were no writes.
//
// The measured numbers depend on this machine and on everything else it is
// doing; docs/benchmarks.md is generated from the CSV, never typed.

#if defined(__APPLE__)
#include <sys/sysctl.h>
#endif
#include <sys/utsname.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "net/line_client.h"
#include "process_harness.h"
#include "raft/client_server.h"
#include "raft/raft_node.h"
#include "sharding/client_router.h"
#include "sharding/metadata_client.h"
#include "sharding/raft_group_client.h"
#include "sharding/shard_map.h"
#include "storage/kv_engine.h"

namespace {

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

struct Options {
    std::string config, workload = "r50", dist = "uniform", bin, work, csv;
    int threads = 8;
    double seconds = 10, warmup = 2;
    int keys = 10000, value_size = 100, run = 1;
    std::uint64_t seed = 1;
};

std::string Key(int i) {
    char buf[16];
    std::snprintf(buf, sizeof buf, "key%08d", i);
    return buf;
}

// Zipf(s = 0.99) over [0, n) via a precomputed CDF.
class Zipf {
public:
    Zipf(int n, double s) : cdf_(n) {
        double sum = 0;
        for (int i = 0; i < n; ++i) sum += 1.0 / std::pow(i + 1, s);
        double acc = 0;
        for (int i = 0; i < n; ++i) {
            acc += 1.0 / std::pow(i + 1, s) / sum;
            cdf_[i] = acc;
        }
    }
    int Next(std::mt19937_64& rng) {
        const double u = std::uniform_real_distribution<double>(0, 1)(rng);
        return static_cast<int>(std::lower_bound(cdf_.begin(), cdf_.end(), u) - cdf_.begin());
    }

private:
    std::vector<double> cdf_;
};

// One client's view of a backend. Each thread gets its own.
struct Client {
    std::function<bool(const std::string&, std::string*)> get;
    std::function<bool(const std::string&, const std::string&)> put;
};

// Phase 5 (M3a): counter totals over the nodes on the write path, from each
// node's STATS line (or, in process, its NodeCounters). Empty for "engine".
using Counters = std::map<std::string, long long>;

void AddStatsLine(const std::string& line, Counters* into) {
    std::size_t pos = 0;
    while ((pos = line.find('=', pos)) != std::string::npos) {
        const std::size_t name_start = line.rfind(' ', pos) + 1;
        const std::string name = line.substr(name_start, pos - name_start);
        const long long v = std::atoll(line.c_str() + pos + 1);
        if (name != "role") (*into)[name] += v;
        ++pos;
    }
}

Counters StatsFrom(const std::vector<sharding::Endpoint>& nodes) {
    Counters total;
    for (const auto& e : nodes) {
        const auto r = net::LineClient::RoundTrip(e.host, e.port, "STATS", 2000);
        if (r && r->rfind("STATS ", 0) == 0) AddStatsLine(*r, &total);
    }
    return total;
}

class Backend {
public:
    virtual ~Backend() = default;
    virtual bool Start() = 0;
    virtual Client MakeClient(int thread) = 0;
    virtual Counters ReadCounters() { return {}; }
};

class EngineBackend : public Backend {
public:
    explicit EngineBackend(const std::string& dir) : dir_(dir) {}
    bool Start() override {
        engine_ = std::make_unique<KVEngine>(dir_);
        return true;
    }
    Client MakeClient(int) override {
        return {[this](const std::string& k, std::string* v) { return engine_->Get(k, v); },
                [this](const std::string& k, const std::string& v) { return engine_->Put(k, v); }};
    }

private:
    std::string dir_;
    std::unique_ptr<KVEngine> engine_;
};

std::string Addr(int port) { return "127.0.0.1:" + std::to_string(port); }

sharding::RaftGroupClientOptions BenchClientOptions() {
    sharding::RaftGroupClientOptions o;
    o.attempt_timeout_ms = 3000;
    o.overall_timeout_ms = 10000;
    // KV_BENCH_ONE_SHOT=1: a new connection per request, as before Phase 5
    // M3d, to measure what persistent connections change.
    const char* one_shot = std::getenv("KV_BENCH_ONE_SHOT");
    o.persistent_connections = !(one_shot != nullptr && std::string(one_shot) == "1");
    return o;
}

class RaftGroupBackend : public Backend {
public:
    RaftGroupBackend(int nodes, const Options& o) : nodes_(nodes), o_(o) {}
    bool Start() override {
        std::string spec;
        for (int i = 0; i < nodes_; ++i) {
            if (i) spec += ",";
            spec += std::to_string(i) + "=" + Addr(kRaft + i) + "/" + Addr(kClient + i);
            endpoints_.push_back({"127.0.0.1", kClient + i});
            if (!harness::PortIsFree(kRaft + i) || !harness::PortIsFree(kClient + i)) {
                std::fprintf(stderr, "port %d/%d busy\n", kRaft + i, kClient + i);
                return false;
            }
        }
        for (int i = 0; i < nodes_; ++i) {
            procs_.push_back(std::make_unique<harness::Process>(
                "meta" + std::to_string(i), o_.bin + "/kv_metadata_server",
                std::vector<std::string>{"--id", std::to_string(i), "--cluster", spec, "--data-dir",
                                         o_.work + "/data"},
                o_.work + "/node" + std::to_string(i) + ".log"));
            if (!procs_.back()->Start()) return false;
        }
        sharding::RaftGroupClient probe(endpoints_, BenchClientOptions());
        return harness::WaitUntil([&] { return probe.Put("warmup", "w").status == sharding::RaftGroupClient::Status::kOk; },
                                  std::chrono::milliseconds(30000), std::chrono::milliseconds(200));
    }
    Client MakeClient(int) override {
        auto c = std::make_shared<sharding::RaftGroupClient>(endpoints_, BenchClientOptions());
        return {[c](const std::string& k, std::string* v) {
                    const auto r = c->Get(k);
                    if (r.status == sharding::RaftGroupClient::Status::kOk) *v = r.value;
                    return r.status == sharding::RaftGroupClient::Status::kOk ||
                           r.status == sharding::RaftGroupClient::Status::kNotFound;
                },
                [c](const std::string& k, const std::string& v) {
                    return c->Put(k, v).status == sharding::RaftGroupClient::Status::kOk;
                }};
    }
    Counters ReadCounters() override { return StatsFrom(endpoints_); }
    ~RaftGroupBackend() override {
        for (auto& p : procs_) p->Terminate(5000);
    }

private:
    static constexpr int kRaft = 42000, kClient = 42010;
    int nodes_;
    Options o_;
    std::vector<sharding::Endpoint> endpoints_;
    std::vector<std::unique_ptr<harness::Process>> procs_;
};

class ShardedBackend : public Backend {
public:
    explicit ShardedBackend(const Options& o) : o_(o) {}
    bool Start() override {
        std::string spec, meta_list;
        for (int i = 0; i < 3; ++i) {
            if (i) {
                spec += ",";
                meta_list += ",";
            }
            spec += std::to_string(i) + "=" + Addr(kMetaRaft + i) + "/" + Addr(kMetaClient + i);
            meta_list += Addr(kMetaClient + i);
            meta_.push_back({"127.0.0.1", kMetaClient + i});
        }
        for (int i = 0; i < 3; ++i) {
            procs_.push_back(std::make_unique<harness::Process>(
                "meta" + std::to_string(i), o_.bin + "/kv_metadata_server",
                std::vector<std::string>{"--id", std::to_string(i), "--cluster", spec, "--data-dir",
                                         o_.work + "/meta"},
                o_.work + "/meta" + std::to_string(i) + ".log"));
            if (!procs_.back()->Start()) return false;
        }
        sharding::ShardMap map;
        map.version = 1;
        map.vnodes = 64;
        for (int s = 0; s < 3; ++s) {
            sharding::ShardInfo info;
            info.id = static_cast<sharding::ShardId>(s);
            for (int n = 0; n < 3; ++n) {
                info.nodes.push_back({Addr(kShardRaft + s * 10 + n), Addr(kShardClient + s * 10 + n)});
            }
            map.shards.push_back(info);
        }
        std::string err;
        if (!map.Validate(&err)) {
            std::fprintf(stderr, "bad map: %s\n", err.c_str());
            return false;
        }
        sharding::MetadataClient metadata(meta_, BenchClientOptions());
        if (!harness::WaitUntil([&] { return metadata.Publish(map.Encode()).status == sharding::MetadataClient::PublishStatus::kOk; },
                                std::chrono::milliseconds(30000), std::chrono::milliseconds(200))) {
            return false;
        }
        for (int s = 0; s < 3; ++s) {
            for (int n = 0; n < 3; ++n) {
                procs_.push_back(std::make_unique<harness::Process>(
                    "s" + std::to_string(s) + "n" + std::to_string(n), o_.bin + "/kv_shard_server",
                    std::vector<std::string>{"--shard", std::to_string(s), "--node", std::to_string(n),
                                             "--metadata", meta_list, "--data-dir", o_.work + "/shard"},
                    o_.work + "/shard" + std::to_string(s) + "_" + std::to_string(n) + ".log"));
                if (!procs_.back()->Start()) return false;
            }
        }
        sharding::ClientRouter probe(meta_);
        return harness::WaitUntil(
            [&] {
                for (int i = 0; i < 30; ++i) {
                    if (probe.Put("warmup" + std::to_string(i), "w").status != sharding::RaftGroupClient::Status::kOk) {
                        return false;
                    }
                }
                return true;
            },
            std::chrono::milliseconds(60000), std::chrono::milliseconds(200));
    }
    Client MakeClient(int) override {
        sharding::ClientRouterOptions ro;
        ro.shard_options.persistent_connections = BenchClientOptions().persistent_connections;
        ro.metadata_options.persistent_connections = ro.shard_options.persistent_connections;
        auto c = std::make_shared<sharding::ClientRouter>(meta_, ro);
        return {[c](const std::string& k, std::string* v) {
                    const auto r = c->Get(k);
                    if (r.status == sharding::RaftGroupClient::Status::kOk) *v = r.value;
                    return r.status == sharding::RaftGroupClient::Status::kOk ||
                           r.status == sharding::RaftGroupClient::Status::kNotFound;
                },
                [c](const std::string& k, const std::string& v) {
                    return c->Put(k, v).status == sharding::RaftGroupClient::Status::kOk;
                }};
    }
    Counters ReadCounters() override {
        std::vector<sharding::Endpoint> shard_nodes;
        for (int s = 0; s < 3; ++s) {
            for (int n = 0; n < 3; ++n) shard_nodes.push_back({"127.0.0.1", kShardClient + s * 10 + n});
        }
        return StatsFrom(shard_nodes);
    }
    ~ShardedBackend() override {
        for (auto it = procs_.rbegin(); it != procs_.rend(); ++it) (*it)->Terminate(5000);
    }

private:
    static constexpr int kMetaRaft = 43000, kMetaClient = 43010, kShardRaft = 43100, kShardClient = 43200;
    Options o_;
    std::vector<sharding::Endpoint> meta_;
    std::vector<std::unique_ptr<harness::Process>> procs_;
};

// Three RaftNodes in this process. Prices ReadIndex: the same leader serves
// GETs either through GetFromLeader or through a plain local Get.
class InProcBackend : public Backend {
public:
    InProcBackend(const Options& o, bool local_reads) : o_(o), local_reads_(local_reads) {}
    bool Start() override {
        for (int i = 0; i < 3; ++i) {
            raft::RaftNodeConfig c;
            c.self_id = static_cast<raft::NodeId>(i);
            c.listen_port = kRaft + i;
            for (int j = 0; j < 3; ++j) {
                if (j != i) c.peers[static_cast<raft::NodeId>(j)] = raft::PeerAddress{"127.0.0.1", kRaft + j};
            }
            const std::string p = o_.work + "/n" + std::to_string(i);
            c.state_path = p + ".state";
            c.log_path = p + ".log";
            c.kv_data_dir = p + ".kv";
            c.election_timer_seed = 100 + i;
            nodes_[i] = std::make_unique<raft::RaftNode>(c);
            if (!nodes_[i]->Start()) return false;
        }
        return harness::WaitUntil(
            [&] {
                for (auto& n : nodes_) {
                    if (n->CurrentRole() == raft::Role::kLeader) {
                        leader_ = n.get();
                        return true;
                    }
                }
                return false;
            },
            std::chrono::milliseconds(10000), std::chrono::milliseconds(20));
    }
    Client MakeClient(int thread) override {
        auto seq = std::make_shared<std::uint64_t>(1);
        const raft::ClientId id = 1000 + static_cast<raft::ClientId>(thread);
        raft::RaftNode* leader = leader_;
        const bool local = local_reads_;
        return {[leader, local](const std::string& k, std::string* v) {
                    if (local) {
                        leader->Get(k, v);
                        return true;
                    }
                    const auto r = leader->GetFromLeader(k, raft::Duration(2000));
                    if (r.status == raft::RaftNode::ReadStatus::kFound) *v = r.value;
                    return r.status == raft::RaftNode::ReadStatus::kFound ||
                           r.status == raft::RaftNode::ReadStatus::kNotFound;
                },
                [leader, id, seq](const std::string& k, const std::string& v) {
                    return leader->ProposePutAndWait(id, (*seq)++, k, v, raft::Duration(2000)).committed;
                }};
    }
    Counters ReadCounters() override {
        Counters total;
        for (auto& n : nodes_) AddStatsLine(" " + n->Counters().Format(), &total);
        return total;
    }
    ~InProcBackend() override {
        for (auto& n : nodes_) {
            if (n) n->Stop();
        }
    }

private:
    static constexpr int kRaft = 44000;
    Options o_;
    bool local_reads_;
    std::unique_ptr<raft::RaftNode> nodes_[3];
    raft::RaftNode* leader_ = nullptr;
};

std::string Fixed(double v) {
    if (v < 0) return "";
    char buf[32];
    std::snprintf(buf, sizeof buf, "%.2f", v);
    return buf;
}

std::string Machine() {
#if defined(__APPLE__)
    char model[256] = {0};
    std::size_t len = sizeof(model);
    if (::sysctlbyname("machdep.cpu.brand_string", model, &len, nullptr, 0) == 0 && model[0]) return model;
#endif
    utsname u{};
    ::uname(&u);
    return std::string(u.sysname) + " " + u.machine;
}

std::string Commit(const std::string& bin) {
    std::string cmd = "git -C '" + bin + "' rev-parse --short HEAD 2>/dev/null";
    FILE* p = ::popen(cmd.c_str(), "r");
    char buf[64] = {0};
    if (p) {
        if (!std::fgets(buf, sizeof buf, p)) buf[0] = 0;
        ::pclose(p);
    }
    std::string s = buf;
    while (!s.empty() && (s.back() == '\n' || s.back() == '\r')) s.pop_back();
    cmd = "git -C '" + bin + "' diff --quiet HEAD -- ':/src' ':/bench' 2>/dev/null || echo dirty";
    p = ::popen(cmd.c_str(), "r");
    char d[16] = {0};
    if (p) {
        if (!std::fgets(d, sizeof d, p)) d[0] = 0;
        ::pclose(p);
    }
    if (d[0] == 'd') s += "+dirty";
    return s.empty() ? "unknown" : s;
}

bool Parse(int argc, char** argv, Options* o) {
    for (int i = 1; i + 1 < argc; i += 2) {
        const std::string f = argv[i], v = argv[i + 1];
        if (f == "--config") o->config = v;
        else if (f == "--workload") o->workload = v;
        else if (f == "--dist") o->dist = v;
        else if (f == "--threads") o->threads = std::atoi(v.c_str());
        else if (f == "--seconds") o->seconds = std::atof(v.c_str());
        else if (f == "--warmup") o->warmup = std::atof(v.c_str());
        else if (f == "--keys") o->keys = std::atoi(v.c_str());
        else if (f == "--value-size") o->value_size = std::atoi(v.c_str());
        else if (f == "--seed") o->seed = std::strtoull(v.c_str(), nullptr, 10);
        else if (f == "--run") o->run = std::atoi(v.c_str());
        else if (f == "--bin") o->bin = v;
        else if (f == "--work") o->work = v;
        else if (f == "--csv") o->csv = v;
        else return false;
    }
    return !o->config.empty() && !o->work.empty() && !o->csv.empty() &&
           (o->workload == "r100" || o->workload == "r50" || o->workload == "r0") &&
           (o->dist == "uniform" || o->dist == "zipf");
}

}  // namespace

int main(int argc, char** argv) {
    Options o;
    if (!Parse(argc, argv, &o)) {
        std::fprintf(stderr,
                     "usage: kv_bench --config engine|raft3|raft5|sharded|inproc-readindex|inproc-local "
                     "--workload r100|r50|r0 [--dist uniform|zipf] [--threads N] [--seconds S] [--warmup S] "
                     "[--keys N] [--value-size B] [--seed N] [--run N] --bin DIR --work DIR --csv FILE\n");
        return 2;
    }
    std::error_code ec;
    fs::remove_all(o.work, ec);
    fs::create_directories(o.work, ec);

    std::unique_ptr<Backend> backend;
    if (o.config == "engine") backend = std::make_unique<EngineBackend>(o.work + "/engine");
    else if (o.config == "raft3") backend = std::make_unique<RaftGroupBackend>(3, o);
    else if (o.config == "raft5") backend = std::make_unique<RaftGroupBackend>(5, o);
    else if (o.config == "sharded") backend = std::make_unique<ShardedBackend>(o);
    else if (o.config == "inproc-readindex") backend = std::make_unique<InProcBackend>(o, false);
    else if (o.config == "inproc-local") backend = std::make_unique<InProcBackend>(o, true);
    else {
        std::fprintf(stderr, "unknown config %s\n", o.config.c_str());
        return 2;
    }
    if (!backend->Start()) {
        std::fprintf(stderr, "kv_bench: %s failed to start (logs in %s)\n", o.config.c_str(), o.work.c_str());
        return 2;
    }

    const std::string value(static_cast<std::size_t>(o.value_size), 'v');
    // Preload every key, in parallel, so reads find data.
    {
        std::vector<std::thread> loaders;
        std::atomic<int> next{0};
        std::atomic<int> failed{0};
        for (int t = 0; t < o.threads; ++t) {
            loaders.emplace_back([&, t] {
                Client c = backend->MakeClient(100 + t);
                for (int i = next++; i < o.keys; i = next++) {
                    if (!c.put(Key(i), value)) ++failed;
                }
            });
        }
        for (auto& l : loaders) l.join();
        if (failed > 0) std::fprintf(stderr, "kv_bench: %d preload writes failed\n", failed.load());
    }

    const int read_pct = o.workload == "r100" ? 100 : (o.workload == "r50" ? 50 : 0);
    Zipf zipf(o.keys, 0.99);
    const auto t_start = Clock::now();
    const auto t_measure = t_start + std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(o.warmup));
    const auto t_end = t_measure + std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(o.seconds));
    std::vector<std::vector<std::uint32_t>> lat(o.threads);
    std::vector<long> errors(o.threads, 0);
    std::vector<std::thread> workers;
    for (int t = 0; t < o.threads; ++t) {
        workers.emplace_back([&, t] {
            Client c = backend->MakeClient(t);
            std::mt19937_64 rng(o.seed * 1000 + static_cast<std::uint64_t>(t));
            std::string got;
            lat[t].reserve(1 << 16);
            while (true) {
                const auto t0 = Clock::now();
                if (t0 >= t_end) break;
                const int k = o.dist == "zipf" ? zipf.Next(rng) : static_cast<int>(rng() % o.keys);
                const bool is_read = static_cast<int>(rng() % 100) < read_pct;
                const bool ok = is_read ? c.get(Key(k), &got) : c.put(Key(k), value);
                const auto t1 = Clock::now();
                if (t0 >= t_measure && t1 <= t_end) {
                    if (ok) {
                        lat[t].push_back(static_cast<std::uint32_t>(
                            std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count()));
                    } else {
                        ++errors[t];
                    }
                }
            }
        });
    }
    std::this_thread::sleep_until(t_measure);
    const Counters before = backend->ReadCounters();
    for (auto& w : workers) w.join();
    const Counters after = backend->ReadCounters();
    const auto delta = [&](const std::string& k) -> double {
        const auto a = after.find(k), b = before.find(k);
        return static_cast<double>((a == after.end() ? 0 : a->second) - (b == before.end() ? 0 : b->second));
    };
    // Per leader-side proposal (one per write), over the measured window.
    // -1 = not measured (engine config, or no writes in the window).
    const double proposals = delta("proposals");
    const double nonempty_appends = delta("append_entries_sent") - delta("append_entries_empty");
    const double fsyncs_per_write = proposals > 0 ? delta("fsyncs") / proposals : -1;
    const double appends_per_write = proposals > 0 ? delta("append_entries_sent") / proposals : -1;
    const double entries_per_append = nonempty_appends > 0 ? delta("entries_sent") / nonempty_appends : -1;
    const double rejected_per_write = proposals > 0 ? delta("append_entries_rejected") / proposals : -1;

    std::vector<std::uint32_t> all;
    long errs = 0;
    for (int t = 0; t < o.threads; ++t) {
        all.insert(all.end(), lat[t].begin(), lat[t].end());
        errs += errors[t];
    }
    std::sort(all.begin(), all.end());
    auto pct = [&](double p) -> std::uint32_t {
        if (all.empty()) return 0;
        const std::size_t i = static_cast<std::size_t>(std::ceil(p * static_cast<double>(all.size()))) - 1;
        return all[std::min(i, all.size() - 1)];
    };
    const double ops_per_sec = static_cast<double>(all.size()) / o.seconds;

    const bool new_file = !fs::exists(o.csv);
    std::ofstream csv(o.csv, std::ios::app);
    if (new_file) {
        csv << "commit,machine,cpus,build,config,workload,dist,threads,seconds,warmup,keys,value_size,seed,run,"
               "ops,errors,ops_per_sec,p50_us,p95_us,p99_us,p999_us,max_us,fsync,"
               "fsyncs_per_write,appends_per_write,entries_per_append,rejected_per_write\n";
    }
#ifdef NDEBUG
    const char* build = "release";
#else
    const char* build = "debug";
#endif
    const char* fsync_env = std::getenv("KV_UNSAFE_NO_FSYNC");
    const char* fsync_mode = (fsync_env && std::string(fsync_env) == "1") ? "off" : "on";
    csv << Commit(o.bin) << ",\"" << Machine() << "\"," << std::thread::hardware_concurrency() << "," << build
        << "," << o.config << "," << o.workload << "," << o.dist << "," << o.threads << "," << o.seconds << ","
        << o.warmup << "," << o.keys << "," << o.value_size << "," << o.seed << "," << o.run << ","
        << all.size() << "," << errs << "," << static_cast<long>(ops_per_sec) << "," << pct(0.50) << ","
        << pct(0.95) << "," << pct(0.99) << "," << pct(0.999) << "," << (all.empty() ? 0 : all.back()) << ","
        << fsync_mode << "," << Fixed(fsyncs_per_write) << "," << Fixed(appends_per_write) << ","
        << Fixed(entries_per_append) << "," << Fixed(rejected_per_write) << "\n";
    std::printf("%s %s %s run %d: %.0f ops/s, p50 %u us, p99 %u us, p99.9 %u us, %ld errors\n", o.config.c_str(),
                o.workload.c_str(), o.dist.c_str(), o.run, ops_per_sec, pct(0.50), pct(0.99), pct(0.999), errs);
    backend.reset();
    fs::remove_all(o.work, ec);
    return 0;
}
