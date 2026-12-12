// Measures how many TIME_WAIT sockets N LineClient round trips leave behind.
//
//   time_wait_burst [n=5000] [port=45200]
//
// A local server thread answers each request line with "OK" and then waits
// for the client to close, so the client closes first and any TIME_WAIT
// socket is the client's. After the burst, counts the TIME_WAIT lines of
// `netstat -an` that mention the port. Prints one line:
//   n=<n> ok=<ok> failed=<failed> seconds=<s> time_wait=<count>
// Used in docs/phase3/line-client-linger.md before and after the change.
#include "net/line_client.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>

int main(int argc, char** argv) {
    const int n = argc > 1 ? std::atoi(argv[1]) : 5000;
    const int port = argc > 2 ? std::atoi(argv[2]) : 45200;

    const int lfd = ::socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    ::setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(static_cast<uint16_t>(port));
    if (::bind(lfd, reinterpret_cast<sockaddr*>(&addr), sizeof addr) < 0 || ::listen(lfd, 64) < 0) {
        std::perror("bind/listen");
        return 2;
    }

    std::thread server([&] {
        for (;;) {
            const int fd = ::accept(lfd, nullptr, nullptr);
            if (fd < 0) continue;
            char c;
            while (::read(fd, &c, 1) == 1 && c != '\n') {
            }
            if (::write(fd, "OK\n", 3) < 0) std::perror("write");
            char buf[16];
            while (::read(fd, buf, sizeof buf) > 0) {
            }
            ::close(fd);
        }
    });

    int ok = 0;
    const auto t0 = std::chrono::steady_clock::now();
    for (int i = 0; i < n; ++i) {
        const auto r = net::LineClient::RoundTrip("127.0.0.1", port, "PING", 2000);
        ok += r && *r == "OK" ? 1 : 0;
    }
    const double seconds =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();

    const std::string cmd = "netstat -an 2>/dev/null | grep TIME_WAIT | grep -c '[.:]" + std::to_string(port) + " '";
    int time_wait = -1;
    if (FILE* p = ::popen(cmd.c_str(), "r")) {
        if (std::fscanf(p, "%d", &time_wait) != 1) time_wait = -1;
        ::pclose(p);
    }

    std::printf("n=%d ok=%d failed=%d seconds=%.2f time_wait=%d\n", n, ok, n - ok, seconds, time_wait);
    std::fflush(stdout);
    // Exit without joining the server thread: waking its accept() would need
    // one more connection, and with the old LineClient the ports may all be
    // in TIME_WAIT by now (the first version of this program hung there).
    std::_Exit(ok == n ? 0 : 1);
}
