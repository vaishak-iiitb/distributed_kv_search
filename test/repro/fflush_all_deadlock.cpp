// Standalone reproducer for Bug F (docs/phase1/wal-fflush-deadlock.md); no project code.
// Build: c++ -std=c++17 -O1 test/repro/fflush_all_deadlock.cpp -o /tmp/fwalk && /tmp/fwalk 10
// Observed on macOS (Darwin 25.6, arm64): hangs; every worker blocked in flockfile.
// Does fflush(nullptr) in one thread deadlock against fopen/fwrite/fclose in others (macOS libc)?
#include <atomic>
#include <chrono>
#include <cstdio>
#include <string>
#include <thread>
#include <vector>
int main(int argc, char** argv) {
    const int seconds = argc > 1 ? std::atoi(argv[1]) : 10;
    std::atomic<bool> stop{false};
    std::atomic<long> flushes{0}, files{0};
    std::vector<std::thread> ts;
    for (int f = 0; f < 3; ++f)
        ts.emplace_back([&] { while (!stop) { std::fflush(nullptr); ++flushes; } });
    for (int w = 0; w < 6; ++w)
        ts.emplace_back([&, w] {
            const std::string path = "f" + std::to_string(w) + ".tmp";
            while (!stop) {
                FILE* fp = std::fopen(path.c_str(), "wb");
                if (!fp) continue;
                std::fwrite("hello", 1, 5, fp);
                std::fflush(fp);
                std::fclose(fp);
                ++files;
            }
        });
    // watchdog: progress must continue
    long last = -1;
    for (int s = 0; s < seconds * 4; ++s) {
        std::this_thread::sleep_for(std::chrono::milliseconds(250));
        const long now = flushes + files;
        if (now == last) { std::printf("STUCK after %.2fs: flushes=%ld files=%ld\n", s / 4.0, flushes.load(), files.load()); std::fflush(stdout); std::_Exit(3); }
        last = now;
    }
    stop = true;
    for (auto& t : ts) t.join();
    std::printf("ok: flushes=%ld files=%ld\n", flushes.load(), files.load());
}
