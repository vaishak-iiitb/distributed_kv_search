#include "raft/client_server.h"

#include <cerrno>
#include <cstdio>
#include <cstdlib>

#include "net/start_failed.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <csignal>
#include <cstring>
#include <sstream>

namespace raft {
namespace {

bool write_all(int fd, const char* data, std::size_t len) {
    std::size_t sent = 0;
    while (sent < len) {
        const ssize_t n = ::write(fd, data + sent, len - sent);
        if (n <= 0) return false;
        sent += static_cast<std::size_t>(n);
    }
    return true;
}

}  // namespace

namespace {

// Benchmark knob ONLY (docs/phase5/sharding-scaling.md, hypothesis H1).
// KV_CLIENT_SERVER_THREADS=<n> overrides the pool size every ClientServer in
// the process is built with, so the server processes the benchmark starts
// can be run with a bigger pool without a rebuild. Unset: the constructor
// argument is used, as before.
std::size_t PoolSizeFromEnv(std::size_t requested) {
    const char* v = std::getenv("KV_CLIENT_SERVER_THREADS");
    if (v == nullptr || *v == '\0') return requested;
    const long n = std::strtol(v, nullptr, 10);
    if (n < 1 || n > 4096) return requested;
    static bool warned = false;
    if (!warned) {
        warned = true;
        std::fprintf(stderr, "NOTE: KV_CLIENT_SERVER_THREADS=%ld: ClientServer pool size overridden\n", n);
    }
    return static_cast<std::size_t>(n);
}

}  // namespace

ClientServer::ClientServer(int port, RaftNode* node,
                           std::map<NodeId, PeerAddress> client_peer_addresses,
                           Duration propose_timeout, std::size_t thread_pool_size)
    : port_(port),
      node_(node),
      client_peer_addresses_(std::move(client_peer_addresses)),
      propose_timeout_(propose_timeout),
      pool_(PoolSizeFromEnv(thread_pool_size)) {}

ClientServer::~ClientServer() { Stop(); }

bool ClientServer::Start() {
    // See Step 8a design notes §4 — writing to a socket whose peer just
    // closed can raise SIGPIPE, whose default disposition would kill
    // this whole process. Safe to call repeatedly.
    std::signal(SIGPIPE, SIG_IGN);

    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
        net::StartFailed("ClientServer", "socket", port_, errno);
        return false;
    }

    int opt = 1;
    ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(static_cast<uint16_t>(port_));

    if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        net::StartFailed("ClientServer", "bind", port_, errno);
        ::close(listen_fd_);
        listen_fd_ = -1;
        return false;
    }
    if (::listen(listen_fd_, 16) < 0) {
        net::StartFailed("ClientServer", "listen", port_, errno);
        ::close(listen_fd_);
        listen_fd_ = -1;
        return false;
    }

    if (!accept_stopper_.Open()) {
        net::StartFailed("ClientServer", "pipe", port_, errno);
        ::close(listen_fd_);
        listen_fd_ = -1;
        return false;
    }

    running_ = true;
    accept_thread_ = std::thread(&ClientServer::AcceptLoop, this);
    return true;
}

void ClientServer::Stop() {
    if (!running_.exchange(false)) return;

    // Wake the accept thread and wait for it BEFORE closing the listening
    // socket: closing it first raced with accept() reading listen_fd_.
    accept_stopper_.Signal();
    if (accept_thread_.joinable()) accept_thread_.join();
    accept_stopper_.Close();
    if (listen_fd_ >= 0) {
        ::close(listen_fd_);
        listen_fd_ = -1;
    }

    {
        std::lock_guard<std::mutex> lock(inbound_mutex_);
        for (int fd : inbound_fds_) {
            ::shutdown(fd, SHUT_RDWR);
        }
    }
    // pool_'s destructor (run via this object's own destructor, after
    // Stop() returns) joins every worker — see design notes §3.2.
}

void ClientServer::AcceptLoop() {
    // Returns -1 only once Stop() has signalled (see net/stoppable_accept.h).
    while (true) {
        const int client_fd = accept_stopper_.Accept(listen_fd_);
        if (client_fd < 0) break;
        NodeCounters::Add(node_->Counters().client_connections);
        pool_.Enqueue([this, client_fd] { HandleClient(client_fd); });
    }
}

void ClientServer::HandleClient(int fd) {
    {
        std::lock_guard<std::mutex> lock(inbound_mutex_);
        inbound_fds_.push_back(fd);
    }

    std::string buffer;
    char chunk[4096];
    bool connection_ok = true;

    while (connection_ok && running_) {
        const ssize_t n = ::read(fd, chunk, sizeof(chunk));
        if (n <= 0) break;
        buffer.append(chunk, static_cast<std::size_t>(n));

        std::size_t newline;
        while ((newline = buffer.find('\n')) != std::string::npos) {
            std::string line = buffer.substr(0, newline);
            if (!line.empty() && line.back() == '\r') line.pop_back();
            buffer.erase(0, newline + 1);

            const std::string response = HandleLine(line);
            if (!write_all(fd, response.data(), response.size())) {
                connection_ok = false;
                break;
            }
        }
    }

    {
        std::lock_guard<std::mutex> lock(inbound_mutex_);
        inbound_fds_.erase(std::remove(inbound_fds_.begin(), inbound_fds_.end(), fd),
                           inbound_fds_.end());
    }
    ::close(fd);
}

std::string ClientServer::FormatProposeOutcome(const RaftNode::ProposeWaitResult& result) {
    if (result.committed) return "OK\n";

    if (!result.durable.persisted) {
        return "ERROR local persistence failure\n";
    }
        if (!result.durable.result.accepted) {
        return NotLeaderResponse();
    }
    return "TIMEOUT\n";
}

std::string ClientServer::NotLeaderResponse() {
    // Return a "NOT_LEADER" response based on the client_peer_addresses_ map.
    // If a leader is known and has a client-facing address, include that.
    // Otherwise, return just "NOT_LEADER".
    const auto hint = node_->KnownLeaderHint();
    if (hint.leader_id.has_value()) {
        const auto it = client_peer_addresses_.find(*hint.leader_id);
        if (it != client_peer_addresses_.end()) {
            return "NOT_LEADER " + it->second.host + ":" +
                   std::to_string(it->second.port) + "\n";
        }
    }
    return "NOT_LEADER\n";
}
void ClientServer::SetKeyGuard(KeyGuard guard) {
    std::shared_ptr<const KeyGuard> shared;
    if (guard) shared = std::make_shared<const KeyGuard>(std::move(guard));
    std::lock_guard<std::mutex> lock(guard_mutex_);
    key_guard_ = std::move(shared);
}

std::string ClientServer::RejectIfNotOwned(const std::string& key) {
    // Copy the pointer under the lock, call the guard outside it: the guard
    // may be slow-ish (a ring lookup) and must not serialize all requests.
    std::shared_ptr<const KeyGuard> guard;
    {
        std::lock_guard<std::mutex> lock(guard_mutex_);
        guard = key_guard_;
    }
    if (!guard) return "";
    return (*guard)(key);
}

std::string ClientServer::HandleLine(const std::string& line) {
    std::istringstream iss(line);
    std::string verb;
    iss >> verb;
    NodeCounters::Add(node_->Counters().client_requests);
    // Phase 5 (M3a): counters for measurement, any node, any role.
    // Reply: "STATS role=<Leader|Follower|Candidate> fsyncs=... ..." (one line).
    if (verb == "STATS") {
        return std::string("STATS role=") + to_string(node_->CurrentRole()) + " " +
               node_->Counters().Format() + "\n";
    }
    // Leadership probe for clients that need to read from the leader
    // (RaftGroupClient::Get). Same redirect answer as a rejected write.
    if (verb == "LEADER") {
        if (node_->CurrentRole() == Role::kLeader) return "LEADER\n";
        return NotLeaderResponse();
    }
    
    if (verb == "GET") {
        std::string key;
        iss >> key;
        if (key.empty()) return "ERROR missing key\n";
        if (const std::string rejection = RejectIfNotOwned(key); !rejection.empty()) {
            return rejection;
        }

        // Flag #2 fix: the leader serves reads only after its election no-op
        // has committed and applied (so a new leader cannot answer from state
        // that is behind entries it already acknowledged).
        //
        // Bug E fix: a node that is not the leader REDIRECTS; it never
        // answers from its own state machine. Before, it fell through to a
        // local read, which is stale whenever the node is behind. That
        // happened even to a client that had just seen this node answer
        // LEADER, if the node stepped down in between, or while the read was
        // waiting for the barrier (reproduced by read_barrier_test).
        const RaftNode::ReadResult read = node_->GetFromLeader(key, propose_timeout_);
        switch (read.status) {
            case RaftNode::ReadStatus::kFound:
                return "VALUE " + read.value + "\n";
            case RaftNode::ReadStatus::kNotFound:
                return "NOT_FOUND\n";
            case RaftNode::ReadStatus::kNotReady:
                return "TIMEOUT\n";  // leader, but the read could not be made safe in time
            case RaftNode::ReadStatus::kNotLeader:
                break;
        }
        return NotLeaderResponse();
    }

    // Flag #3: PUTV <client_id> <seq> <key> <version> <value>. A conditional
    // put that takes effect only if <version> is greater than the version
    // stored with the key. OK means the entry committed, not that it won;
    // the client reads the key back.
    if (verb == "PUTV") {
        ClientId client_id = 0;
        SequenceNum sequence_num = 0;
        std::string key;
        std::uint64_t version = 0;
        if (!(iss >> client_id >> sequence_num >> key >> version)) {
            return "ERROR malformed PUTV\n";
        }
        if (const std::string rejection = RejectIfNotOwned(key); !rejection.empty()) {
            return rejection;
        }
        std::string value;
        std::getline(iss, value);
        if (!value.empty() && value.front() == ' ') value.erase(0, 1);

        const auto result = node_->ProposePutIfNewerAndWait(client_id, sequence_num, key, version,
                                                            value, propose_timeout_);
        return FormatProposeOutcome(result);
    }

    if (verb == "PUT") {
        ClientId client_id = 0;
        SequenceNum sequence_num = 0;
        std::string key;
        if (!(iss >> client_id >> sequence_num >> key)) {
            return "ERROR malformed PUT\n";
        }
        if (const std::string rejection = RejectIfNotOwned(key); !rejection.empty()) {
            return rejection;
        }
        std::string value;
        std::getline(iss, value);
        if (!value.empty() && value.front() == ' ') value.erase(0, 1);

        const auto result =
            node_->ProposePutAndWait(client_id, sequence_num, key, value, propose_timeout_);
        return FormatProposeOutcome(result);
    }

    if (verb == "DELETE") {
        ClientId client_id = 0;
        SequenceNum sequence_num = 0;
        std::string key;
        if (!(iss >> client_id >> sequence_num >> key)) {
            return "ERROR malformed DELETE\n";
        }
        if (const std::string rejection = RejectIfNotOwned(key); !rejection.empty()) {
            return rejection;
        }

        const auto result =
            node_->ProposeDeleteAndWait(client_id, sequence_num, key, propose_timeout_);
        return FormatProposeOutcome(result);
    }

    return "ERROR unknown command\n";
}

}  // namespace raft