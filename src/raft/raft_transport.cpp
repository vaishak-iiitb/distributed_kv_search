#include "raft/raft_transport.h"

#include <cerrno>

#include "net/start_failed.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <csignal>
#include <cstring>

namespace raft {
namespace {

void write_u32_le(std::string& out, std::uint32_t v) {
    for (int i = 0; i < 4; ++i) out.push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
}

// Blocking read of exactly 4 bytes. False on EOF/error.
bool read_u32_le_blocking(int fd, std::uint32_t& out) {
    char buf[4];
    std::size_t got = 0;
    while (got < 4) {
        const ssize_t n = ::read(fd, buf + got, 4 - got);
        if (n <= 0) return false;
        got += static_cast<std::size_t>(n);
    }
    out = static_cast<std::uint32_t>(static_cast<unsigned char>(buf[0])) |
          (static_cast<std::uint32_t>(static_cast<unsigned char>(buf[1])) << 8) |
          (static_cast<std::uint32_t>(static_cast<unsigned char>(buf[2])) << 16) |
          (static_cast<std::uint32_t>(static_cast<unsigned char>(buf[3])) << 24);
    return true;
}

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

RaftTransport::RaftTransport(NodeId self_id, int listen_port,
                             std::map<NodeId, PeerAddress> peers,
                             MessageHandler on_message, std::size_t thread_pool_size)
    : self_id_(self_id),
      listen_port_(listen_port),
      peers_(std::move(peers)),
      on_message_(std::move(on_message)) {
    (void)thread_pool_size;
    for (const auto& [id, address] : peers_) {
        (void)address;
        peers_out_.emplace(id, std::make_unique<Outbound>());
    }
}

RaftTransport::~RaftTransport() { Stop(); }

bool RaftTransport::Start() {
    // Writing to a TCP socket after the peer has closed its end can
    // raise SIGPIPE, whose DEFAULT disposition terminates the entire
    // process immediately — not just the one failing write(). This is a
    // standard requirement for any code doing raw socket I/O without a
    // framework underneath it; missing it here surfaced exactly when a
    // node's peer disappeared mid-test (Step 8b's leader-failure test).
    // Safe to call repeatedly — it only sets a process-wide signal
    // disposition, idempotently, even with multiple RaftTransport
    // instances in one process (as in the test suite).
    std::signal(SIGPIPE, SIG_IGN);

    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
        net::StartFailed("RaftTransport", "socket", listen_port_, errno);
        return false;
    }

    int opt = 1;
    ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(static_cast<uint16_t>(listen_port_));

    if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        net::StartFailed("RaftTransport", "bind", listen_port_, errno);
        ::close(listen_fd_);
        listen_fd_ = -1;
        return false;
    }
    if (::listen(listen_fd_, 16) < 0) {
        net::StartFailed("RaftTransport", "listen", listen_port_, errno);
        ::close(listen_fd_);
        listen_fd_ = -1;
        return false;
    }

    if (!accept_stopper_.Open()) {
        net::StartFailed("RaftTransport", "pipe", listen_port_, errno);
        ::close(listen_fd_);
        listen_fd_ = -1;
        return false;
    }

    running_ = true;
    accept_thread_ = std::thread(&RaftTransport::AcceptLoop, this);
    for (auto& [id, out] : peers_out_) {
        Outbound& o = *out;
        {
            std::lock_guard<std::mutex> lock(o.mutex);
            o.stopping = false;
        }
        o.thread = std::thread([this, id = id, &o] { SenderLoop(id, o); });
    }
    return true;
}

void RaftTransport::Stop() {
    if (!running_.exchange(false)) return;  // already stopped

    // Wake the accept thread and wait for it BEFORE closing the listening
    // socket: closing it first raced with accept() reading listen_fd_.
    accept_stopper_.Signal();
    if (accept_thread_.joinable()) accept_thread_.join();
    accept_stopper_.Close();
    if (listen_fd_ >= 0) {
        ::close(listen_fd_);
        listen_fd_ = -1;
    }

    // Unblock every inbound connection's blocked read — see design
    // notes §3.4 for why this is required, not optional, for clean
    // shutdown. shutdown() only, never close() here: each connection's
    // own HandleInboundConnection call closes itself once unblocked.
    {
        std::lock_guard<std::mutex> lock(inbound_mutex_);
        for (int fd : inbound_fds_) {
            ::shutdown(fd, SHUT_RDWR);
        }
    }
    // Every reader's fd was registered by the accept thread before the
    // reader started, and the accept thread is joined, so each reader is
    // now unblocked or about to be. After this, none can call on_message_.
    for (auto& r : readers_) r.thread.join();
    readers_.clear();

    // Stop the sender threads. shutdown() unblocks one stuck in write() to
    // a peer that stopped reading; the thread itself closes the socket.
    for (auto& [id, out] : peers_out_) {
        (void)id;
        Outbound& o = *out;
        {
            std::lock_guard<std::mutex> lock(o.mutex);
            o.stopping = true;
            if (o.fd >= 0) ::shutdown(o.fd, SHUT_RDWR);
        }
        o.wake.notify_all();
    }
    for (auto& [id, out] : peers_out_) {
        (void)id;
        if (out->thread.joinable()) out->thread.join();
        std::lock_guard<std::mutex> lock(out->mutex);
        out->frames.clear();  // a restarted transport starts empty
    }
}

void RaftTransport::AcceptLoop() {
    // Returns -1 only once Stop() has signalled (see net/stoppable_accept.h).
    while (true) {
        const int client_fd = accept_stopper_.Accept(listen_fd_);
        if (client_fd < 0) break;
        JoinFinishedReaders();
        // Registered here, before the reader exists, so a Stop() that has
        // already begun can't miss this fd when it shuts readers down.
        {
            std::lock_guard<std::mutex> lock(inbound_mutex_);
            inbound_fds_.push_back(client_fd);
        }
        auto done = std::make_shared<std::atomic<bool>>(false);
        readers_.push_back(InboundReader{std::thread([this, client_fd, done] {
                                             HandleInboundConnection(client_fd);
                                             done->store(true);
                                         }),
                                         done});
    }
}

void RaftTransport::JoinFinishedReaders() {
    for (auto it = readers_.begin(); it != readers_.end();) {
        if (it->done->load()) {
            it->thread.join();
            it = readers_.erase(it);
        } else {
            ++it;
        }
    }
}

void RaftTransport::HandleInboundConnection(int fd) {
    // fd is already in inbound_fds_ (AcceptLoop put it there).
    // Handshake: the connecting peer's NodeId, 4 raw bytes, before any
    // Step 1 frame — see design notes §2.2 for why this is required.
    std::uint32_t peer_id_raw = 0;
    bool ok = read_u32_le_blocking(fd, peer_id_raw);
    const NodeId peer_id = static_cast<NodeId>(peer_id_raw);

    std::string buffer;
    char chunk[4096];
    while (ok && running_) {
        const ssize_t n = ::read(fd, chunk, sizeof(chunk));
        if (n <= 0) break;  // peer closed, or shutdown() from Stop()
        buffer.append(chunk, static_cast<std::size_t>(n));

        while (true) {
            const DecodeResult result = decode_frame(buffer);
            if (result.status == DecodeStatus::kNeedMore) break;
            if (result.status == DecodeStatus::kCorrupt) {
                ok = false;
                break;
            }
            if (result.message) on_message_(peer_id, *result.message);
            buffer.erase(0, result.consumed);
        }
    }

    // Remove from the tracked set BEFORE closing — see design notes
    // §3.4 for why that order specifically prevents Stop() from ever
    // acting on a reused file descriptor.
    {
        std::lock_guard<std::mutex> lock(inbound_mutex_);
        inbound_fds_.erase(std::remove(inbound_fds_.begin(), inbound_fds_.end(), fd),
                           inbound_fds_.end());
    }
    ::close(fd);
}

int RaftTransport::Connect(NodeId to) const {
    const auto it = peers_.find(to);
    if (it == peers_.end()) return -1;  // unknown peer id

    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(it->second.port));
    if (::inet_pton(AF_INET, it->second.host.c_str(), &addr.sin_addr) <= 0) {
        ::close(fd);
        return -1;
    }

    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        ::close(fd);
        return -1;  // peer unreachable right now — the message is dropped
    }

    std::string preamble;
    write_u32_le(preamble, static_cast<std::uint32_t>(self_id_));
    if (!write_all(fd, preamble.data(), preamble.size())) {
        ::close(fd);
        return -1;
    }
    return fd;
}

void RaftTransport::SenderLoop(NodeId to, Outbound& o) {
    std::unique_lock<std::mutex> lock(o.mutex);
    while (true) {
        o.wake.wait(lock, [&] { return o.stopping || !o.frames.empty(); });
        if (o.stopping) break;
        // Everything queued goes out in one write, in queue order.
        std::string batch;
        while (!o.frames.empty()) {
            batch += o.frames.front();
            o.frames.pop_front();
        }
        int fd = o.fd;
        lock.unlock();
        if (fd < 0) {
            fd = Connect(to);
            lock.lock();
            if (fd < 0) continue;  // unreachable: these frames are dropped
            if (o.stopping) {      // Stop() could not see this fd to shut it down
                ::close(fd);
                break;
            }
            o.fd = fd;
            lock.unlock();
        }
        const bool ok = write_all(fd, batch.data(), batch.size());
        lock.lock();
        if (!ok) {
            ::close(o.fd);
            o.fd = -1;  // the next frame re-dials
        }
    }
    if (o.fd >= 0) {
        ::close(o.fd);
        o.fd = -1;
    }
}

void RaftTransport::Send(NodeId to, const Message& message) {
    const auto it = peers_out_.find(to);
    if (it == peers_out_.end()) return;  // unknown peer id: dropped
    std::string frame = encode_frame(message);
    Outbound& o = *it->second;
    {
        std::lock_guard<std::mutex> lock(o.mutex);
        // Raft tolerates lost messages; an unbounded queue to a dead peer
        // it does not tolerate. Drop the oldest: newer ones supersede it.
        if (o.frames.size() >= kMaxQueuedFrames) o.frames.pop_front();
        o.frames.push_back(std::move(frame));
    }
    o.wake.notify_one();
}

}  // namespace raft
