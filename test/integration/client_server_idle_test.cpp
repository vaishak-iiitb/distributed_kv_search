// Phase 5 (M3d): idle client connections do not stop a node from serving.
//
// Before M3d, ClientServer served each connection on one of 4 pool threads
// for the connection's whole life. Four clients that connected and then
// sent nothing held all 4 threads, and every other client waited (STATUS
// limitation #5, the same shape as Bug G in the Raft transport). That was
// known from reading the code; this test shows it. With persistent client
// connections (M3d's client side) it would happen in normal use, not only
// with misbehaving clients.
//
// Checks:
//   1. With 8 idle connections open, a PUT from a 9th is answered OK
//      within 1 s.
//   2. One connection carries many requests, one after another.
//   3. Above max_connections a new connection gets "ERROR busy".
//   4. Stop() returns promptly with idle connections still open.
//   5. RaftGroupClient, 2,000 writes against the real server: with
//      persistent connections the node accepts 1 connection; with one-shot
//      connections (as before M3d) it accepts 2,000. Numbers printed.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "net/line_client.h"
#include "raft/client_server.h"
#include "raft/raft_node.h"
#include "sharding/raft_group_client.h"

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

constexpr int kRaftPort = 46400;
constexpr int kClientPort = 46410;
const std::string kPrefix = "client_server_idle_scratch";

void RemoveAll() {
    std::error_code ec;
    fs::remove(kPrefix + ".state", ec);
    fs::remove(kPrefix + ".log", ec);
    fs::remove_all(kPrefix + ".kv", ec);
}

raft::RaftNodeConfig SingleNodeConfig() {
    raft::RaftNodeConfig cfg;
    cfg.self_id = 0;
    cfg.listen_port = kRaftPort;
    cfg.state_path = kPrefix + ".state";
    cfg.log_path = kPrefix + ".log";
    cfg.kv_data_dir = kPrefix + ".kv";
    cfg.election_timeout_min = raft::Duration(50);
    cfg.election_timeout_max = raft::Duration(100);
    cfg.heartbeat_interval = raft::Duration(20);
    cfg.election_timer_seed = 7;
    return cfg;
}

int Connect(int port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        ::close(fd);
        return -1;
    }
    timeval tv{2, 0};  // no read in this test may hang the run
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    return fd;
}

// Sends one line on an open connection and reads one line back.
std::optional<std::string> Exchange(int fd, const std::string& line) {
    const std::string out = line + "\n";
    if (::write(fd, out.data(), out.size()) != static_cast<ssize_t>(out.size())) return std::nullopt;
    std::string in;
    char c;
    while (::read(fd, &c, 1) == 1) {
        if (c == '\n') return in;
        in.push_back(c);
    }
    return std::nullopt;
}

std::optional<std::string> ReadLine(int fd) {
    std::string in;
    char c;
    while (::read(fd, &c, 1) == 1) {
        if (c == '\n') return in;
        in.push_back(c);
    }
    return std::nullopt;
}

bool WaitForLeader(raft::RaftNode& node) {
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (std::chrono::steady_clock::now() < deadline) {
        if (node.CurrentRole() == raft::Role::kLeader) return true;
        std::this_thread::sleep_for(10ms);
    }
    return false;
}

void test_idle_connections_do_not_block_others() {
    RemoveAll();
    raft::RaftNode node(SingleNodeConfig());
    CHECK(node.Start());
    CHECK(WaitForLeader(node));
    raft::ClientServer server(kClientPort, &node, {});
    CHECK(server.Start());

    // 1. Eight clients connect and say nothing.
    std::vector<int> idle;
    for (int i = 0; i < 8; ++i) idle.push_back(Connect(kClientPort));
    for (int fd : idle) CHECK(fd >= 0);
    std::this_thread::sleep_for(100ms);  // let the server accept them all

    const auto start = std::chrono::steady_clock::now();
    const auto reply = net::LineClient::RoundTrip("127.0.0.1", kClientPort, "PUT 1 1 k v", 1000);
    const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - start)
                        .count();
    std::printf("9th client: %s after %lld ms\n", reply ? reply->c_str() : "(no reply)",
                static_cast<long long>(ms));
    CHECK(reply.has_value() && *reply == "OK");

    // 2. One of the idle connections now carries many requests in turn.
    int answered = 0;
    for (int i = 0; i < 100; ++i) {
        const std::string key = "p" + std::to_string(i);
        const auto put = Exchange(idle[0], "PUT 2 " + std::to_string(i + 1) + " " + key + " v" +
                                               std::to_string(i));
        const auto get = Exchange(idle[0], "GET " + key);
        if (put && *put == "OK" && get && *get == "VALUE v" + std::to_string(i)) ++answered;
    }
    CHECK(answered == 100);

    // 4. Stop with the idle connections still open must not hang.
    const auto stop_start = std::chrono::steady_clock::now();
    server.Stop();
    const auto stop_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - stop_start)
                             .count();
    std::printf("Stop() with %zu open connections: %lld ms\n", idle.size(),
                static_cast<long long>(stop_ms));
    CHECK(stop_ms < 2000);
    for (int fd : idle) {
        if (fd >= 0) ::close(fd);
    }
    node.Stop();
    RemoveAll();
}

void test_connections_above_the_cap_are_refused() {
    RemoveAll();
    raft::RaftNode node(SingleNodeConfig());
    CHECK(node.Start());
    CHECK(WaitForLeader(node));
    raft::ClientServer server(kClientPort, &node, {});
    server.SetMaxConnections(2);
    CHECK(server.Start());

    const int a = Connect(kClientPort);
    const int b = Connect(kClientPort);
    CHECK(a >= 0 && b >= 0);
    std::this_thread::sleep_for(100ms);
    const int c = Connect(kClientPort);
    CHECK(c >= 0);
    const auto refused = ReadLine(c);
    CHECK(refused.has_value() && *refused == "ERROR busy");
    // The two admitted connections still work.
    const auto ok = Exchange(a, "PUT 3 1 cap v");
    CHECK(ok.has_value() && *ok == "OK");
    // Closing one frees a slot.
    ::close(b);
    std::this_thread::sleep_for(100ms);
    const int d = Connect(kClientPort);
    const auto after = d >= 0 ? Exchange(d, "GET cap") : std::nullopt;
    CHECK(after.has_value() && *after == "VALUE v");

    server.Stop();
    for (int fd : {a, c, d}) {
        if (fd >= 0) ::close(fd);
    }
    node.Stop();
    RemoveAll();
}

std::uint64_t ConnectionsFor(raft::RaftNode& node, bool persistent, int writes) {
    sharding::RaftGroupClientOptions o;
    o.client_id = persistent ? 501 : 502;
    o.persistent_connections = persistent;
    sharding::RaftGroupClient client({sharding::Endpoint{"127.0.0.1", kClientPort}}, o);
    const auto before = node.Counters().client_connections.load();
    int ok = 0;
    for (int i = 0; i < writes; ++i) {
        if (client.Put("c" + std::to_string(i), "v").status == sharding::RaftGroupClient::Status::kOk) ++ok;
    }
    CHECK(ok == writes);
    return node.Counters().client_connections.load() - before;
}

void test_persistent_client_opens_one_connection() {
    RemoveAll();
    raft::RaftNode node(SingleNodeConfig());
    CHECK(node.Start());
    CHECK(WaitForLeader(node));
    raft::ClientServer server(kClientPort, &node, {});
    CHECK(server.Start());
    constexpr int kWrites = 2000;
    const auto persistent = ConnectionsFor(node, true, kWrites);
    const auto one_shot = ConnectionsFor(node, false, kWrites);
    std::printf("%d writes: server accepted %llu connection(s) persistent, %llu one-shot\n", kWrites,
                static_cast<unsigned long long>(persistent), static_cast<unsigned long long>(one_shot));
    CHECK(persistent == 1);
    CHECK(one_shot == static_cast<std::uint64_t>(kWrites));
    server.Stop();
    node.Stop();
    RemoveAll();
}

}  // namespace

int main() {
    test_idle_connections_do_not_block_others();
    test_connections_above_the_cap_are_refused();
    test_persistent_client_opens_one_connection();
    if (g_failures == 0) {
        std::printf("client_server_idle_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "client_server_idle_test: %d check(s) failed\n", g_failures);
    return 1;
}
