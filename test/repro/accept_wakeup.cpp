// Does shutdown() or close() of a listening socket wake a thread blocked in accept()?
// Used by docs/phase3/accept-shutdown.md. Build: c++ -std=c++17 test/repro/accept_wakeup.cpp -o /tmp/aw
// Run: /tmp/aw (shutdown), /tmp/aw close (close). macOS 25.6 arm64: shutdown -> -1, not woken; close -> woken.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <thread>
int main(int argc, char**) {
    const bool use_close = argc > 1;
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = 0; a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    bind(fd, (sockaddr*)&a, sizeof a); listen(fd, 4);
    std::atomic<bool> returned{false};
    std::thread t([&] { int c = accept(fd, nullptr, nullptr); std::printf("accept returned %d\n", c); returned = true; });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    if (use_close) close(fd); else std::printf("shutdown -> %d\n", shutdown(fd, SHUT_RDWR));
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    std::printf("%s: accept woke within 1 s: %s\n", use_close ? "close" : "shutdown", returned ? "yes" : "no");
    std::fflush(stdout);
    _exit(0);
}
