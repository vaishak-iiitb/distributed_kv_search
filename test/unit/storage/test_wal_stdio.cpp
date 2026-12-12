// Regression test: Wal::Append must not deadlock against C stdio used by
// other threads in the same process.
//
// Wal::Append used to call std::fflush(nullptr) ("flush every C stdio
// stream") after each record. The WAL writes through an std::fstream, so that
// call flushed nothing of its own. It did lock every open FILE in the
// process, and on macOS's libc it deadlocks against another thread that is
// opening, writing and closing FILEs at the same time. In this codebase that
// other thread is raft persistence (fopen/fwrite/fclose for term, vote and
// log) of another node in the same process: metadata_group_test hung in its
// Group destructor with one thread stuck in Wal::Append -> fflush(nullptr)
// -> flockfile while holding its node's mutex. See docs/STATUS.md.
//
// The test runs WAL appends and stdio file churn side by side and fails if
// progress stops for 3 seconds. The watchdog reports with write(2) and
// _exit(), because a deadlocked process cannot be trusted to printf.

#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>
#include <vector>

#include "storage/wal.h"

namespace {

void Report(const std::string& line) {
    const std::string out = line + "\n";
    (void)!::write(2, out.data(), out.size());
}

}  // namespace

int main() {
    constexpr int kWalThreads = 3;
    constexpr int kStdioThreads = 6;
    constexpr int kRunMs = 4000;

    std::atomic<bool> stop{false};
    std::atomic<long> appends{0};
    std::atomic<long> files{0};
    std::vector<std::thread> threads;

    for (int w = 0; w < kWalThreads; ++w) {
        threads.emplace_back([&, w] {
            const std::string path = "test_wal_stdio_" + std::to_string(w) + ".log";
            std::remove(path.c_str());
            Wal wal(path);
            for (long i = 0; !stop.load(); ++i) {
                wal.Append("k" + std::to_string(i % 100), "v", OpType::kPut);
                ++appends;
            }
        });
    }
    for (int s = 0; s < kStdioThreads; ++s) {
        threads.emplace_back([&, s] {
            const std::string path = "test_wal_stdio_file_" + std::to_string(s) + ".tmp";
            while (!stop.load()) {
                FILE* f = std::fopen(path.c_str(), "wb");
                if (f == nullptr) continue;
                std::fwrite("state", 1, 5, f);
                std::fflush(f);
                std::fclose(f);
                ++files;
            }
            std::remove(path.c_str());
        });
    }

    // Watchdog in its own thread, alive until every worker has been joined:
    // a deadlock can start at any moment, including during shutdown.
    std::atomic<bool> joined{false};
    std::thread watchdog([&] {
        long last = -1;
        int still = 0;
        int after_stop = 0;
        while (!joined.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            if (stop.load()) {
                if (++after_stop >= 30) {
                    Report("test_wal_stdio: DEADLOCK - workers did not finish within 3 s of stop (appends=" +
                           std::to_string(appends.load()) + ", files=" + std::to_string(files.load()) + ")");
                    std::_Exit(1);
                }
                continue;
            }
            const long now = appends.load() + files.load();
            still = (now == last) ? still + 1 : 0;
            last = now;
            if (still >= 30) {
                Report("test_wal_stdio: DEADLOCK - no WAL append or file write for 3 s (appends=" +
                       std::to_string(appends.load()) + ", files=" + std::to_string(files.load()) + ")");
                std::_Exit(1);
            }
        }
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    stop.store(true);
    for (auto& th : threads) th.join();
    joined.store(true);
    watchdog.join();
    for (int w = 0; w < kWalThreads; ++w) {
        std::remove(("test_wal_stdio_" + std::to_string(w) + ".log").c_str());
    }
    Report("test_wal_stdio: all checks passed (" + std::to_string(appends.load()) + " appends, " +
           std::to_string(files.load()) + " stdio files)");
    return 0;
}
