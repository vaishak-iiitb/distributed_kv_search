// Flag B (deposed leader reads) with REAL processes: three kv_metadata_server
// processes form one Raft group (no key guard, so any key works).
//
// Each round:
//   1. Put k = v1 through the leader L.
//   2. SIGSTOP L. To the others this is a partition; to L no time passes.
//   3. The other two elect a new leader; Put k = v2 through it (acknowledged).
//   4. Send "GET k" to L's client port WHILE L is stopped: the kernel queues
//      the connection and the request. Then SIGCONT L.
//   5. L wakes up with two things waiting: the client's GET and the new
//      leader's heartbeats (higher term). Without ReadIndex, if L serves the
//      GET first it answers VALUE v1: stale. With ReadIndex, L must first
//      hear from a majority in its own term, which it cannot, so the answer
//      is NOT_LEADER or TIMEOUT, never v1.
//
// Before the fix this fails only in the rounds where the GET wins the race
// (see docs/mutations.md for the measured rate); the deterministic version is
// deposed_leader_read_test (in-process partition). This one shows the same
// property end to end with real binaries, sockets and SIGSTOP.
//
// Usage: deposed_leader_process_test [build_dir]
// Exit: 0 pass, 1 a check failed, 2 environment problem.

#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "net/line_client.h"
#include "process_harness.h"
#include "sharding/raft_group_client.h"

namespace {

using namespace std::chrono_literals;
namespace fs = std::filesystem;
using sharding::RaftGroupClient;

int g_failures = 0;
#define CHECK(cond)                                                                       \
    do {                                                                                  \
        if (!(cond)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                                 \
        }                                                                                 \
    } while (0)

constexpr int kNodes = 3;
constexpr int kRounds = 5;
constexpr int kRaftBase = 22000;
constexpr int kClientBase = 22010;

std::string Addr(int port) { return "127.0.0.1:" + std::to_string(port); }

std::string Ask(int port, const std::string& line, int timeout_ms) {
    const auto r = net::LineClient::RoundTrip("127.0.0.1", port, line, timeout_ms);
    return r.has_value() ? *r : std::string("<no reply>");
}

int FindLeader(const std::vector<int>& candidates, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        for (int i : candidates) {
            if (Ask(kClientBase + i, "LEADER", 200) == "LEADER") return i;
        }
        std::this_thread::sleep_for(50ms);
    }
    return -1;
}

RaftGroupClient MakeClient(const std::vector<int>& nodes) {
    std::vector<sharding::Endpoint> endpoints;
    for (int i : nodes) endpoints.push_back({"127.0.0.1", kClientBase + i});
    sharding::RaftGroupClientOptions o;
    o.overall_timeout_ms = 15000;
    return RaftGroupClient(endpoints, o);
}

void Round(int round, std::vector<std::unique_ptr<harness::Process>>& procs) {
    const int L = FindLeader({0, 1, 2}, 15s);
    CHECK(L >= 0);
    if (L < 0) return;
    std::vector<int> others;
    for (int i = 0; i < kNodes; ++i) {
        if (i != L) others.push_back(i);
    }
    const std::string key = "k" + std::to_string(round);

    // 1. v1 through L.
    auto all = MakeClient({0, 1, 2});
    CHECK(all.Put(key, "v1").status == RaftGroupClient::Status::kOk);

    // 2. Freeze L.
    CHECK(procs[L]->Pause());

    // 3. New leader among the others; v2 acknowledged through it.
    const int N = FindLeader(others, 15s);
    CHECK(N >= 0);
    auto majority = MakeClient(others);
    const auto put2 = majority.Put(key, "v2");
    CHECK(put2.status == RaftGroupClient::Status::kOk);

    // 4. Queue a GET at the frozen L, then wake it.
    auto pending = std::async(std::launch::async,
                              [L, key] { return Ask(kClientBase + L, "GET " + key, 8000); });
    std::this_thread::sleep_for(200ms);  // connection + request are in L's kernel buffers
    CHECK(procs[L]->Resume());
    const std::string answer = pending.get();

    // 5. Never the overwritten value.
    std::printf("round %d: leader %d frozen, new leader %d, GET %s at the old leader -> %s\n", round,
                L, N, key.c_str(), answer.c_str());
    CHECK(answer != "VALUE v1");
    CHECK(answer == "VALUE v2" || answer == "TIMEOUT" || answer.rfind("NOT_LEADER", 0) == 0);

    // The group must still serve the acknowledged value.
    const auto got = all.Get(key);
    CHECK(got.status == RaftGroupClient::Status::kOk && got.value == "v2");
}

}  // namespace

int main(int argc, char** argv) {
    const std::string bin_dir =
        argc > 1 ? argv[1] : fs::weakly_canonical(fs::path(argv[0])).parent_path().string();
    const std::string binary = bin_dir + "/kv_metadata_server";
    if (!fs::exists(binary)) {
        std::fprintf(stderr, "missing %s (build it, or pass the build directory)\n", binary.c_str());
        return 2;
    }
    for (int i = 0; i < kNodes; ++i) {
        for (int port : {kRaftBase + i, kClientBase + i}) {
            if (!harness::PortIsFree(port)) {
                std::fprintf(stderr, "port %d is busy (leaked servers? pkill kv_metadata_server)\n", port);
                return 2;
            }
        }
    }
    const std::string work =
        (fs::temp_directory_path() / ("deposed_leader_process_test_" + std::to_string(::getpid()))).string();
    std::error_code ec;
    fs::remove_all(work, ec);
    fs::create_directories(work + "/logs", ec);
    if (ec) {
        std::fprintf(stderr, "cannot create %s\n", work.c_str());
        return 2;
    }

    std::string cluster;
    for (int i = 0; i < kNodes; ++i) {
        if (i > 0) cluster += ",";
        cluster += std::to_string(i) + "=" + Addr(kRaftBase + i) + "/" + Addr(kClientBase + i);
    }
    std::vector<std::unique_ptr<harness::Process>> procs;
    for (int i = 0; i < kNodes; ++i) {
        procs.push_back(std::make_unique<harness::Process>(
            "meta" + std::to_string(i), binary,
            std::vector<std::string>{"--id", std::to_string(i), "--cluster", cluster, "--data-dir",
                                     work + "/data"},
            work + "/logs/meta" + std::to_string(i) + ".log"));
        CHECK(procs.back()->Start());
    }

    for (int round = 0; round < kRounds && g_failures == 0; ++round) Round(round, procs);

    for (auto& p : procs) {
        p->Resume();  // a stopped process cannot act on SIGTERM
        const int code = p->Terminate(5000);
        if (code != 0) std::fprintf(stderr, "%s: exit code %d\n", p->name().c_str(), code);
        CHECK(code == 0);
    }

    if (g_failures == 0) {
        fs::remove_all(work, ec);
        std::printf("deposed_leader_process_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "deposed_leader_process_test: %d check(s) failed; logs in %s/logs\n", g_failures,
                 work.c_str());
    return 1;
}
