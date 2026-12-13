#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "net/stoppable_accept.h"
#include "raft/rpc.h"

namespace raft {

struct PeerAddress {
    std::string host;
    int port = 0;
};

// Real TCP transport for Raft's inter-node RPCs, using Step 1's framed
// binary wire format. Separate from TCPServer (client-facing KV text
// protocol, different port, different purpose) — see design notes §2.1.
//
// Delivers (NodeId, Message) pairs to a callback. Does NOT call into
// PersistentRaftNode and is not responsible for making that safe under
// concurrency — that wiring is Step 8b's job (see design notes §3.4's
// closing note and §4's last row).
class RaftTransport {
public:
    using MessageHandler = std::function<void(NodeId from, const Message& message)>;

    // `peers` must list every OTHER node in the cluster (not self).
    // `thread_pool_size` is no longer used (Phase 5, M3c: one sender thread
    // per peer); it stays so existing callers compile unchanged.
    RaftTransport(NodeId self_id, int listen_port, std::map<NodeId, PeerAddress> peers,
                 MessageHandler on_message, std::size_t thread_pool_size = 4);
    ~RaftTransport();

    RaftTransport(const RaftTransport&) = delete;
    RaftTransport& operator=(const RaftTransport&) = delete;

    // Binds, listens, and starts accepting connections on a background
    // thread. False on any socket setup failure.
    bool Start();

    // Stops accepting new connections, unblocks and closes every
    // connection (inbound and outbound), and joins background threads.
    // Safe to call more than once. The destructor calls this too.
    void Stop();

    // Best-effort, asynchronous send: encodes `message`, queues it for
    // `to`'s sender thread and returns immediately. `to` must be a real
    // peer id from the `peers` map, never kBroadcast — see design notes
    // §3.2 for why that expansion happens one layer up. Silently drops the
    // message if the peer is unreachable (design notes §2.4), or if more
    // than kMaxQueuedFrames are already waiting for it.
    //
    // Phase 5 (M3c): messages to one peer are written in the order Send()
    // was called for them, so (TCP being ordered) they arrive in that order.
    void Send(NodeId to, const Message& message);

    // A peer that is down must not make the queue grow without bound.
    static constexpr std::size_t kMaxQueuedFrames = 4096;

private:
    void AcceptLoop();
    void HandleInboundConnection(int fd);
    // One per peer, created in the constructor and never added or removed,
    // so peers_out_ itself needs no lock. Each has its own sender thread,
    // which alone dials and writes the peer's outbound socket.
    struct Outbound {
        std::mutex mutex;
        std::condition_variable wake;
        std::deque<std::string> frames;  // encoded, in Send() order
        bool stopping = false;
        int fd = -1;  // written only by the sender thread, under mutex
        std::thread thread;
    };
    void SenderLoop(NodeId to, Outbound& out);
    // Dials `to` and sends the handshake. -1 if that fails.
    int Connect(NodeId to) const;

    NodeId self_id_;
    int listen_port_;
    std::map<NodeId, PeerAddress> peers_;
    MessageHandler on_message_;

    // Written in Start() before the accept thread exists, closed in Stop()
    // after it is joined: never touched by two threads at once.
    int listen_fd_ = -1;
    net::AcceptStopper accept_stopper_;
    std::atomic<bool> running_{false};
    std::thread accept_thread_;

    std::map<NodeId, std::unique_ptr<Outbound>> peers_out_;

    std::mutex inbound_mutex_;
    std::vector<int> inbound_fds_;  // every currently-accepted connection — see design notes §3.4

    // One thread per inbound connection, NOT pool tasks: a reader blocks for
    // the connection's whole life, and readers on the pool starved Send() in
    // a 5-node group (docs/phase3/transport-starvation.md). Touched only by
    // the accept thread, and by Stop() after it has joined the accept thread.
    struct InboundReader {
        std::thread thread;
        std::shared_ptr<std::atomic<bool>> done;
    };
    std::vector<InboundReader> readers_;
    void JoinFinishedReaders();

};

}  // namespace raft