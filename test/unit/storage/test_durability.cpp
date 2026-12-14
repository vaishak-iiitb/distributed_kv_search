// Phase 5 (M4): every durable write takes the sync path it is supposed to.
//
// These tests check that the syncs HAPPEN (which call, how many, and the
// directory syncs after creating or renaming a file). They cannot show
// that the data then survives a power loss; that is what the LazyFS test
// is for (docs/phase5/durability.md).
//
// Checks:
//   - filesync: SyncFile / SyncDir succeed; on macOS they use F_FULLFSYNC
//     (counted), elsewhere fsync(); ParentDir.
//   - Wal with WalSync::kEveryWrite: one sync per Append, plus a directory
//     sync when the file is created; WalSync::kNone: no sync at all.
//   - KVEngine with kEveryWrite: a memtable flush syncs the new SSTable
//     and its directory before the WAL is removed; with kNone nothing is
//     synced. Data written with kEveryWrite is read back after a restart.

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>

#include "storage/file_sync.h"
#include "storage/kv_engine.h"
#include "storage/wal.h"

namespace {

namespace fs = std::filesystem;

int g_failures = 0;
#define CHECK(cond)                                                                       \
    do {                                                                                  \
        if (!(cond)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                                 \
        }                                                                                 \
    } while (0)

struct Snapshot {
    std::uint64_t full, plain, dirs;
};
Snapshot Now() {
    auto& c = filesync::counts();
    return {c.full_fsyncs.load(), c.plain_fsyncs.load(), c.dir_syncs.load()};
}
std::uint64_t Syncs(const Snapshot& a, const Snapshot& b) { return (b.full - a.full) + (b.plain - a.plain); }

void test_parent_dir() {
    CHECK(filesync::ParentDir("a/b/c.log") == "a/b");
    CHECK(filesync::ParentDir("c.log") == ".");
    CHECK(filesync::ParentDir("/c.log") == "/");
    CHECK(filesync::ParentDir("/x/y") == "/x");
}

void test_sync_file_and_dir() {
    const std::string dir = "durability_test_scratch_sync";
    fs::remove_all(dir);
    fs::create_directories(dir);
    const std::string path = dir + "/f.bin";
    { std::ofstream(path) << "hello"; }
    const Snapshot before = Now();
    CHECK(filesync::SyncFile(path));
    CHECK(filesync::SyncDir(dir));
    const Snapshot after = Now();
    CHECK(Syncs(before, after) == 2);  // the file and the directory
    CHECK(after.dirs - before.dirs == 1);
#if defined(__APPLE__)
    // APFS supports F_FULLFSYNC: the plain-fsync fallback must not be what ran.
    CHECK(after.full - before.full == 2);
    CHECK(after.plain - before.plain == 0);
#else
    CHECK(after.plain - before.plain == 2);
#endif
    CHECK(!filesync::SyncFile(dir + "/missing"));
    fs::remove_all(dir);
}

void test_wal_every_write_syncs_each_append() {
    const std::string dir = "durability_test_scratch_wal";
    fs::remove_all(dir);
    fs::create_directories(dir);
    {
        const Snapshot before = Now();
        Wal wal(dir + "/every.log", WalSync::kEveryWrite);
        const Snapshot created = Now();
        CHECK(created.dirs - before.dirs == 1);  // the new file's directory entry
        for (int i = 0; i < 10; ++i) CHECK(wal.Append("k" + std::to_string(i), "v", OpType::kPut));
        const Snapshot after = Now();
        CHECK(Syncs(created, after) == 10);
        CHECK(after.dirs == created.dirs);
    }
    {
        Wal reopened(dir + "/every.log", WalSync::kEveryWrite);  // existing file: no directory sync needed
        std::size_t n = reopened.Replay([](const WalRecord&) {});
        CHECK(n == 10);
    }
    {
        const Snapshot before = Now();
        Wal wal(dir + "/none.log", WalSync::kNone);
        for (int i = 0; i < 10; ++i) CHECK(wal.Append("k", "v", OpType::kPut));
        const Snapshot after = Now();
        CHECK(Syncs(before, after) == 0);
        CHECK(after.dirs == before.dirs);
    }
    fs::remove_all(dir);
}

// A small memtable threshold makes the engine flush to an SSTable.
void test_engine_flush_syncs_sstable_before_removing_wal() {
    const std::string dir = "durability_test_scratch_engine";
    fs::remove_all(dir);
    constexpr std::size_t kThreshold = 2048;
    const std::string value(100, 'x');
    {
        KVEngine engine(dir, kThreshold, 100, WalSync::kEveryWrite);
        const Snapshot before = Now();
        int puts = 0;
        // Write until a flush has happened (an .sst file appears).
        while (puts < 200) {
            CHECK(engine.Put("key" + std::to_string(puts), value));
            ++puts;
            bool has_sst = false;
            for (const auto& e : fs::directory_iterator(dir)) has_sst |= e.path().extension() == ".sst";
            if (has_sst) break;
        }
        const Snapshot after = Now();
        CHECK(puts < 200);
        // One sync per Put (WAL), plus for the flush: the SSTable file, its
        // directory, and the directory entry of the next WAL.
        CHECK(Syncs(before, after) >= static_cast<std::uint64_t>(puts) + 2);
        CHECK(after.dirs - before.dirs >= 2);
        std::printf("kEveryWrite: %d puts, 1 flush -> %llu syncs, %llu of them directories\n", puts,
                    static_cast<unsigned long long>(Syncs(before, after)),
                    static_cast<unsigned long long>(after.dirs - before.dirs));
    }
    {
        KVEngine engine(dir, kThreshold, 100, WalSync::kEveryWrite);
        std::string v;
        CHECK(engine.Get("key0", &v) && v == value);  // from the SSTable
        CHECK(engine.Get("key1", &v) && v == value);
    }
    fs::remove_all(dir);
    {
        KVEngine engine(dir, kThreshold, 100, WalSync::kNone);
        const Snapshot before = Now();
        for (int i = 0; i < 100; ++i) CHECK(engine.Put("key" + std::to_string(i), value));
        const Snapshot after = Now();
        CHECK(Syncs(before, after) == 0);
        CHECK(after.dirs == before.dirs);
    }
    fs::remove_all(dir);
}

// Bug L (Phase 5, M6; first shown by fuzz_wal_recover). A crash leaves a
// torn record at the end of the WAL. The engine recovers, keeps appending
// to the same WAL, and acknowledges new writes; those writes must survive
// the NEXT restart. Before the fix they followed the torn bytes, where
// replay stops, and were lost.
void test_engine_write_after_torn_wal_tail_survives_restart() {
    const std::string dir = "durability_test_scratch_torn_wal";
    fs::remove_all(dir);
    {
        KVEngine engine(dir, 1 << 20, 100, WalSync::kEveryWrite);
        CHECK(engine.Put("before", "1"));
    }
    std::string wal_path;
    for (const auto& e : fs::directory_iterator(dir)) {
        if (e.path().extension() == ".log") wal_path = e.path().string();
    }
    CHECK(!wal_path.empty());
    {
        // A record header whose write was cut short: checksum and lengths,
        // part of the key, nothing else.
        std::ofstream torn(wal_path, std::ios::binary | std::ios::app);
        const char header[] = "\x11\x22\x33\x44\x05\x00\x00\x00\x01\x00\x00\x00ab";
        torn.write(header, sizeof(header) - 1);
    }
    {
        KVEngine engine(dir, 1 << 20, 100, WalSync::kEveryWrite);
        std::string v;
        CHECK(engine.Get("before", &v) && v == "1");
        CHECK(engine.Put("after", "2"));  // acknowledged
    }
    {
        KVEngine engine(dir, 1 << 20, 100, WalSync::kEveryWrite);
        std::string v;
        CHECK(engine.Get("before", &v) && v == "1");
        CHECK(engine.Get("after", &v) && v == "2");
    }
    fs::remove_all(dir);
}

}  // namespace

int main() {
    test_parent_dir();
    test_sync_file_and_dir();
    test_wal_every_write_syncs_each_append();
    test_engine_flush_syncs_sstable_before_removing_wal();
    test_engine_write_after_torn_wal_tail_survives_restart();
    if (g_failures == 0) {
        std::printf("test_durability: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "test_durability: %d check(s) failed\n", g_failures);
    return 1;
}
