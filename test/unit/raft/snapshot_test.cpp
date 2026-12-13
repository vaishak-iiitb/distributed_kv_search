// Phase 5 (M5): snapshot files, the engine checkpoint, and the pure core's
// handling of a log that starts after a snapshot.

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include "raft/snapshot.h"
#include "raft/state_machine.h"
#include "storage/kv_engine.h"

namespace fs = std::filesystem;
using namespace raft;

static int g_failures = 0;
#define CHECK(cond)                                                                       \
    do {                                                                                  \
        if (!(cond)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                                 \
        }                                                                                 \
    } while (0)

namespace {

const std::string kRoot = "snapshot_test_scratch";

void Reset() {
    std::error_code ec;
    fs::remove_all(kRoot, ec);
    fs::create_directories(kRoot, ec);
}

SnapshotMeta SampleMeta(LogIndex index) {
    SnapshotMeta m;
    m.last_included_index = index;
    m.last_included_term = 4;
    m.dedup[7] = 12;
    m.dedup[900] = 1;
    return m;
}

// fill() that writes files of the given sizes, like a checkpoint would.
std::function<bool(const std::string&, std::vector<std::string>*)> Files(std::vector<std::size_t> sizes) {
    return [sizes](const std::string& dir, std::vector<std::string>* names) {
        fs::create_directories(dir);
        for (std::size_t i = 0; i < sizes.size(); ++i) {
            const std::string name = "sst_" + std::to_string(i) + ".sst";
            std::ofstream(dir + "/" + name, std::ios::binary) << std::string(sizes[i], 'x');
            names->push_back(name);
        }
        return true;
    };
}

// --- manifest ----------------------------------------------------------------

void test_manifest_round_trip() {
    SnapshotMeta m = SampleMeta(42);
    m.files.push_back({"sst_3.sst", 100});
    m.files.push_back({"sst_9.sst", 0});
    const auto back = DecodeManifest(EncodeManifest(m));
    CHECK(back.has_value());
    if (!back) return;
    CHECK(back->last_included_index == 42);
    CHECK(back->last_included_term == 4);
    CHECK(back->dedup == m.dedup);
    CHECK(back->files.size() == 2);
    CHECK(back->files[0].name == "sst_3.sst" && back->files[0].size == 100);
    CHECK(back->files[1].name == "sst_9.sst" && back->files[1].size == 0);
}

void test_manifest_rejects_damage() {
    const std::string text = EncodeManifest(SampleMeta(42));
    std::string flipped = text;
    flipped[flipped.find("42")] = '3';  // a changed index
    CHECK(!DecodeManifest(flipped).has_value());
    CHECK(!DecodeManifest(text.substr(0, text.size() / 2)).has_value());  // cut short
    CHECK(!DecodeManifest("").has_value());
    // A file name that would escape the snapshot directory.
    SnapshotMeta evil = SampleMeta(1);
    evil.files.push_back({"../x", 1});
    CHECK(!DecodeManifest(EncodeManifest(evil)).has_value());
}

// --- store -------------------------------------------------------------------

void test_store_create_load_latest_and_prune() {
    Reset();
    SnapshotStore store(kRoot + "/snaps", /*sync=*/true);
    CHECK(!store.LoadLatest().has_value());
    CHECK(store.Create(SampleMeta(10), Files({5, 7})));
    CHECK(store.Create(SampleMeta(20), Files({3})));
    CHECK(store.Create(SampleMeta(30), Files({})));
    CHECK(!store.Create(SampleMeta(30), Files({})));  // one snapshot per index
    auto latest = store.LoadLatest();
    CHECK(latest.has_value() && latest->meta.last_included_index == 30);
    store.Prune(2);
    std::size_t dirs = 0;
    for (const auto& e : fs::directory_iterator(kRoot + "/snaps")) (void)e, ++dirs;
    CHECK(dirs == 2);
    CHECK(!fs::exists(kRoot + "/snaps/" + SnapshotStore::DirName(10)));
    latest = store.LoadLatest();
    CHECK(latest.has_value() && latest->meta.last_included_index == 30);
    CHECK(latest.has_value() && latest->meta.dedup == SampleMeta(30).dedup);
}

void test_store_skips_unfinished_and_damaged_snapshots() {
    Reset();
    SnapshotStore store(kRoot + "/snaps", /*sync=*/false);
    CHECK(store.Create(SampleMeta(10), Files({5})));
    // A crash before the rename: a temp dir, even with a MANIFEST in it.
    CHECK(store.Create(SampleMeta(20), Files({5})));
    fs::rename(kRoot + "/snaps/" + SnapshotStore::DirName(20), kRoot + "/snaps/" + SnapshotStore::DirName(20) + ".tmp");
    // A snapshot whose file was cut short.
    CHECK(store.Create(SampleMeta(30), Files({5})));
    fs::resize_file(kRoot + "/snaps/" + SnapshotStore::DirName(30) + "/sst_0.sst", 2);
    // A snapshot dir with no MANIFEST at all.
    fs::create_directories(kRoot + "/snaps/" + SnapshotStore::DirName(40));

    const auto latest = store.LoadLatest();
    CHECK(latest.has_value() && latest->meta.last_included_index == 10);
    store.Prune(5);
    CHECK(!fs::exists(kRoot + "/snaps/" + SnapshotStore::DirName(20) + ".tmp"));
}

void test_failed_fill_leaves_nothing() {
    Reset();
    SnapshotStore store(kRoot + "/snaps", /*sync=*/false);
    CHECK(!store.Create(SampleMeta(10), [](const std::string& dir, std::vector<std::string>*) {
        fs::create_directories(dir);
        return false;
    }));
    CHECK(!store.LoadLatest().has_value());
    CHECK(!fs::exists(kRoot + "/snaps/" + SnapshotStore::DirName(10) + ".tmp"));
}

// --- engine checkpoint -------------------------------------------------------

void test_engine_checkpoint_is_a_consistent_copy() {
    Reset();
    const std::string live = kRoot + "/live";
    const std::string cp = kRoot + "/cp";
    std::vector<std::string> files;
    {
        // A tiny memtable so the engine flushes and compacts on its own too.
        KVEngine engine(live, /*memtable_threshold_bytes=*/256, /*compaction_threshold_files=*/3);
        for (int i = 0; i < 100; ++i) CHECK(engine.Put("k" + std::to_string(i), "v" + std::to_string(i)));
        CHECK(engine.Delete("k5"));
        CHECK(engine.Checkpoint(cp, /*sync=*/true, &files));
        CHECK(!files.empty());
        // Changes after the checkpoint, compaction included, must not reach it.
        for (int i = 0; i < 100; ++i) CHECK(engine.Put("k" + std::to_string(i), "new"));
        CHECK(engine.Put("k5", "back"));
    }
    KVEngine copy(cp);
    std::string v;
    CHECK(copy.Get("k0", &v) && v == "v0");
    CHECK(copy.Get("k99", &v) && v == "v99");
    CHECK(!copy.Get("k5", &v));  // the tombstone came along
    KVEngine still_live(live);
    CHECK(still_live.Get("k0", &v) && v == "new");
}

void test_engine_checkpoint_of_empty_engine() {
    Reset();
    std::vector<std::string> files;
    KVEngine engine(kRoot + "/empty");
    CHECK(engine.Checkpoint(kRoot + "/empty_cp", /*sync=*/false, &files));
    CHECK(files.empty());
    CHECK(fs::exists(kRoot + "/empty_cp"));
}

// --- pure core: a follower whose log starts after a snapshot -----------------

AppendEntriesRequest Append(LogIndex prev, Term prev_term, std::vector<LogEntry> entries, LogIndex commit) {
    AppendEntriesRequest r;
    r.term = 5;
    r.leader_id = 0;
    r.prev_log_index = prev;
    r.prev_log_term = prev_term;
    r.entries = std::move(entries);
    r.leader_commit = commit;
    return r;
}

RaftState CompactedFollower() {
    RaftState s;
    s.self_id = 1;
    s.current_term = 5;
    for (int i = 1; i <= 10; ++i) s.log.append(3, "e" + std::to_string(i));
    s.commit_index = 10;
    s.last_applied = 10;
    s.log.compact_through(8);  // holds 9, 10
    return s;
}

const AppendEntriesResponse* Reply(const HandleResult& r) {
    for (const auto& m : r.messages) {
        if (const auto* a = std::get_if<AppendEntriesResponse>(&m.message)) return a;
    }
    return nullptr;
}

void test_follower_accepts_prev_below_its_base() {
    RaftState s = CompactedFollower();
    // The leader is behind on what this follower holds: prev = 5, entries
    // 6..11. 6..8 are in the snapshot, 9..10 match, 11 is new.
    std::vector<LogEntry> entries;
    for (int i = 6; i <= 10; ++i) entries.push_back({3, "e" + std::to_string(i)});
    entries.push_back({5, "e11"});
    const HandleResult r = handle(s, 0, Received<AppendEntriesRequest>{Append(5, 3, entries, 11)}, 3);
    const auto* reply = Reply(r);
    CHECK(reply != nullptr && reply->success && reply->match_index == 11);
    CHECK(s.log.last_index() == 11 && s.log.base_index() == 8);
    CHECK(s.log.at(11).has_value() && s.log.at(11)->command == "e11");
    CHECK(s.commit_index == 11);
    CHECK(r.to_apply.size() == 1 && r.to_apply[0].command == "e11");
}

void test_follower_checks_prev_at_its_base() {
    RaftState s = CompactedFollower();
    auto r = handle(s, 0, Received<AppendEntriesRequest>{Append(8, 3, {}, 10)}, 3);
    CHECK(Reply(r) != nullptr && Reply(r)->success);
    r = handle(s, 0, Received<AppendEntriesRequest>{Append(8, 2, {}, 10)}, 3);  // wrong term at the base
    CHECK(Reply(r) != nullptr && !Reply(r)->success);
}

void test_heartbeat_below_base_does_not_truncate() {
    RaftState s = CompactedFollower();
    const auto r = handle(s, 0, Received<AppendEntriesRequest>{Append(2, 3, {}, 10)}, 3);
    CHECK(Reply(r) != nullptr && Reply(r)->success && Reply(r)->match_index == 2);
    CHECK(s.log.last_index() == 10 && s.log.base_index() == 8);
    CHECK(!r.truncated_to.has_value());
}

}  // namespace

int main() {
    test_manifest_round_trip();
    test_manifest_rejects_damage();
    test_store_create_load_latest_and_prune();
    test_store_skips_unfinished_and_damaged_snapshots();
    test_failed_fill_leaves_nothing();
    test_engine_checkpoint_is_a_consistent_copy();
    test_engine_checkpoint_of_empty_engine();
    test_follower_accepts_prev_below_its_base();
    test_follower_checks_prev_at_its_base();
    test_heartbeat_below_base_does_not_truncate();
    std::error_code ec;
    fs::remove_all(kRoot, ec);
    if (g_failures == 0) {
        std::printf("snapshot_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "snapshot_test: %d check(s) failed\n", g_failures);
    return 1;
}
