#pragma once

#include <optional>
#include <string>

namespace net {

// One-shot, deadline-bounded client for the project's newline-terminated
// text protocols (ClientServer's PUT/GET/DELETE/LEADER lines, and the
// Phase 1 TCPServer). Connect, send ONE line, read ONE line, close.
//
// Why one-shot and not a persistent connection: after a leader change a
// persistent connection points at the wrong node and has to be torn down
// anyway. A fresh connection per request makes "retry somewhere else" the
// same code path as "first try", at the cost of a TCP handshake per request
// (negligible on localhost, and fine for control-plane traffic).
class LineClient {
public:
    // Returns the response line WITHOUT its trailing "\n" (and without a
    // trailing "\r" if present). Returns std::nullopt on ANY failure:
    // unparseable host, connect refused/timeout, send failure, peer closed
    // before a full line arrived, or `timeout_ms` elapsed in total.
    //
    // `timeout_ms` bounds the WHOLE exchange (connect + send + receive), not
    // each step. Only IPv4 dotted-quad hosts and "localhost" are supported
    // (no DNS lookup — a resolver call can block far past any deadline).
    static std::optional<std::string> RoundTrip(const std::string& host, int port,
                                                const std::string& request_line,
                                                int timeout_ms);
};

// Phase 5 (M3d). A kept-open connection to one address, for the same line
// protocols: one request line, one response line, many times over one
// socket. Saves a TCP handshake (and a socket) per request.
//
// Not thread-safe: one exchange at a time (RaftGroupClient already holds its
// mutex for a whole operation). Dials on first use and after any failure.
//
// If a REUSED connection fails before any byte of the reply arrives (the
// server closed it while idle, or restarted), RoundTrip dials once more and
// sends the line again. That is safe for this project's protocols: GET,
// LEADER and STATS only read, and a write carries (client_id, seq), so a
// second copy is dropped at apply time (Step 9a). A failure on a fresh
// connection, or after part of a reply, is returned as std::nullopt.
class LineConnection {
public:
    LineConnection(std::string host, int port);
    ~LineConnection();

    LineConnection(const LineConnection&) = delete;
    LineConnection& operator=(const LineConnection&) = delete;

    // Same contract as LineClient::RoundTrip; `timeout_ms` bounds the whole
    // call, a redial included. After a failure the connection is closed.
    std::optional<std::string> RoundTrip(const std::string& request_line, int timeout_ms);

    // Closes the connection now (with RST, like LineClient, when it is idle).
    void Close();

    // How many times this object has opened a connection (tests, bench).
    int connects() const { return connects_; }

private:
    std::string host_;
    int port_;
    int fd_ = -1;
    int connects_ = 0;
};

}  // namespace net