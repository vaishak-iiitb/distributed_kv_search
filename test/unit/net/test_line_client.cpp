// LineClient: one request per connection, and how that connection ends.
//
// A connection closed normally (FIN) by the side that closes first leaves that
// side's socket in TIME_WAIT (30 s on macOS). LineClient closes first, once
// per request, so a busy client used to pile up TIME_WAIT sockets until
// connect() failed with EADDRNOTAVAIL (docs/phase3/live-map-refresh.md, and
// it broke a `git push` during the Bug G loops). After a complete response
// line it now closes with SO_LINGER {on, 0}: the kernel sends RST and frees
// the port at once. The server can see which one it got: a read after the
// client has gone returns 0 after a FIN, and fails with ECONNRESET after a
// RST.
#include "net/line_client.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstdio>
#include <string>
#include <thread>

namespace {

int g_failures = 0;

#define CHECK(cond)                                                                    \
    do {                                                                               \
        if (!(cond)) {                                                                 \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                              \
        }                                                                              \
    } while (0)

int Listen(int port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(static_cast<uint16_t>(port));
    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof addr) < 0 || ::listen(fd, 8) < 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

enum class Ending { kUnknown, kFin, kReset, kOther };

// Serves one connection: reads a line, optionally answers, then reads once
// more to see how the client ended the connection.
Ending ServeOne(int listen_fd, const char* reply) {
    const int fd = ::accept(listen_fd, nullptr, nullptr);
    if (fd < 0) return Ending::kOther;
    std::string got;
    char c;
    while (got.find('\n') == std::string::npos && ::read(fd, &c, 1) == 1) got.push_back(c);
    if (reply) {
        const std::string r = reply;
        if (::write(fd, r.data(), r.size()) < 0) std::perror("write");
    } else {
        ::close(fd);  // hang up without answering
        return Ending::kUnknown;
    }
    char buf[16];
    const ssize_t n = ::read(fd, buf, sizeof buf);
    const int err = errno;
    ::close(fd);
    if (n == 0) return Ending::kFin;
    if (n < 0 && err == ECONNRESET) return Ending::kReset;
    return Ending::kOther;
}

void test_complete_exchange_ends_with_reset_not_time_wait() {
    const int lfd = Listen(45100);
    CHECK(lfd >= 0);
    if (lfd < 0) return;
    std::atomic<Ending> ending{Ending::kUnknown};
    std::thread server([&] { ending = ServeOne(lfd, "PONG\n"); });
    const auto reply = net::LineClient::RoundTrip("127.0.0.1", 45100, "PING", 2000);
    server.join();
    ::close(lfd);
    CHECK(reply.has_value() && *reply == "PONG");
    CHECK(ending.load() == Ending::kReset);
}

void test_server_hanging_up_without_a_line_is_a_failure() {
    const int lfd = Listen(45101);
    CHECK(lfd >= 0);
    if (lfd < 0) return;
    std::thread server([&] { (void)ServeOne(lfd, nullptr); });
    const auto reply = net::LineClient::RoundTrip("127.0.0.1", 45101, "PING", 2000);
    server.join();
    ::close(lfd);
    CHECK(!reply.has_value());
}

void test_reply_without_newline_then_close_is_a_failure() {
    const int lfd = Listen(45102);
    CHECK(lfd >= 0);
    if (lfd < 0) return;
    std::thread server([&] {
        const int fd = ::accept(lfd, nullptr, nullptr);
        char c;
        while (::read(fd, &c, 1) == 1 && c != '\n') {
        }
        if (::write(fd, "PART", 4) < 0) std::perror("write");
        ::close(fd);
    });
    const auto reply = net::LineClient::RoundTrip("127.0.0.1", 45102, "PING", 2000);
    server.join();
    ::close(lfd);
    CHECK(!reply.has_value());
}

}  // namespace

int main() {
    test_complete_exchange_ends_with_reset_not_time_wait();
    test_server_hanging_up_without_a_line_is_a_failure();
    test_reply_without_newline_then_close_is_a_failure();
    if (g_failures == 0) {
        std::printf("test_line_client: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "test_line_client: %d check(s) failed\n", g_failures);
    return 1;
}
