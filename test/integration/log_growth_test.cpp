// Phase 5 (M5): snapshots bound the log, and restart starts from them.
//
// Before M5 the Raft log grew forever and every restart applied the whole
// of it again (STATUS.md, limitation #1). With snapshot_threshold_entries
// set, a node checkpoints its KV engine every `threshold` applied entries
// and drops all but `snapshot_keep_entries` of the log before that point.
//
//   1. One node, 5,000 writes, threshold 50, keep 20: the log file holds
//      fewer than 200 entries, a restart applies fewer than 200, and every
//      write is still there.
//   2. The apply-time dedup table survives a restart from a snapshot: a
//      retried (client_id, sequence_num) from before the snapshot is not
//      applied twice.
//   3. Three nodes, 2,000 writes: every node's log stays short, and after
//      all three restart, every write reads back from the leader.

#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "raft/command.h"
#include "raft/persistence.h"
#include "raft/raft_node.h"
#include "raft/snapshot.h"

namespace {

using namespace std::chrono_literals;
namespace fs = std::filesystem;

int g_failures = 0;
#define CHECK(cond)                                                                       \
    do {                                                                                  \
        if (!(cond)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                                 \
        }                                                                                 \
    } while (0)

int kNodes = 1;
int kBasePort = 46500;
constexpr std::uint64_t kThreshold = 50;
constexpr std::uint64_t kKeep = 20;
const std::string kPrefix = "log_growth_scratch";

std::string PathFor(int id, const char* ext) { return kPrefix + "_n" + std::to_string(id) + ext; }

raft::RaftNodeConfig MakeConfig(int id) {
    raft::RaftNodeConfig cfg;
    cfg.self_id = static_cast<raft::NodeId>(id);
    cfg.listen_port = kBasePort + id;
    for (int peer = 0; peer < kNodes; ++peer) {
        if (peer != id) cfg.peers[static_cast<raft::NodeId>(peer)] = {"127.0.0.1", kBasePort + peer};
    }
    cfg.state_path = PathFor(id, ".state");
    cfg.log_path = PathFor(id, ".log");
    cfg.kv_data_dir = PathFor(id, ".kv");
    cfg.election_timeout_min = raft::Duration(150);
    cfg.election_timeout_max = raft::Duration(300);
    cfg.heartbeat_interval = raft::Duration(40);
    cfg.election_timer_seed = 700 + id;
    cfg.snapshot_threshold_entries = kThreshold;
    cfg.snapshot_keep_entries = kKeep;
    return cfg;
}

void RemoveAll() {
    std::error_code ec;
    for (int id = 0; id < 3; ++id) {
        fs::remove(PathFor(id, ".state"), ec);
        fs::remove(PathFor(id, ".log"), ec);
        fs::remove(PathFor(id, ".log.tmp"), ec);
        fs::remove_all(PathFor(id, ".kv"), ec);
    }
}

template <typename Pred>
bool WaitUntil(Pred pred, std::chrono::milliseconds limit) {
    const auto deadline = std::chrono::steady_clock::now() + limit;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(10ms);
    }
    return pred();
}

std::optional<int> WaitForLeader(std::vector<std::unique_ptr<raft::RaftNode>>& nodes) {
    std::optional<int> found;
    WaitUntil(
        [&] {
            for (int i = 0; i < kNodes; ++i) {
                if (nodes[i]->CurrentRole() == raft::Role::kLeader) {
                    found = i;
                    return true;
                }
            }
            return false;
        },
        3000ms);
    return found;
}

void StartAll(std::vector<std::unique_ptr<raft::RaftNode>>& nodes) {
    nodes.clear();
    for (int id = 0; id < kNodes; ++id) {
        nodes.push_back(std::make_unique<raft::RaftNode>(MakeConfig(id)));
        CHECK(nodes.back()->Start());
    }
}

void StopAll(std::vector<std::unique_ptr<raft::RaftNode>>& nodes) {
    for (auto& n : nodes) n->Stop();
    nodes.clear();
}

// Entries in a node's log file (not counting the snapshot it starts after).
std::size_t LogFileEntries(int id) {
    raft::PersistedLogStore store(PathFor(id, ".log"));
    return store.Replay([](raft::Term, const std::string&) {});
}

std::size_t SnapshotDirs(int id) {
    std::error_code ec;
    std::size_t n = 0;
    const fs::path dir = fs::path(PathFor(id, ".kv")) / "snapshots";
    if (!fs::exists(dir, ec)) return 0;
    for (const auto& e : fs::directory_iterator(dir, ec)) {
        if (e.is_directory() && e.path().filename().string().rfind("snap-", 0) == 0) ++n;
    }
    return n;
}

std::string Key(int i) { return "k" + std::to_string(i); }
std::string Value(int i) { return "v" + std::to_string(i); }

// Writes keys [0, count) from `threads` threads, each as its own client.
int WriteKeys(raft::RaftNode& leader, int count, int threads) {
    std::atomic<int> committed{0};
    std::vector<std::thread> pool;
    for (int t = 0; t < threads; ++t) {
        pool.emplace_back([&, t] {
            raft::SequenceNum seq = 0;
            for (int i = t; i < count; i += threads) {
                const auto w = leader.ProposePutAndWait(1000 + t, ++seq, Key(i), Value(i), raft::Duration(5000));
                if (w.committed) ++committed;
            }
        });
    }
    for (auto& th : pool) th.join();
    return committed.load();
}

int CountMissingFromLeader(raft::RaftNode& leader, int count) {
    int missing = 0;
    for (int i = 0; i < count; ++i) {
        const auto r = leader.GetFromLeader(Key(i), raft::Duration(3000));
        if (r.status != raft::RaftNode::ReadStatus::kFound || r.value != Value(i)) ++missing;
    }
    return missing;
}

void test_single_node_log_stays_short_and_restart_is_short() {
    kNodes = 1;
    kBasePort = 46500;
    RemoveAll();
    constexpr int kWrites = 5000;
    std::vector<std::unique_ptr<raft::RaftNode>> nodes;
    StartAll(nodes);
    const auto leader = WaitForLeader(nodes);
    CHECK(leader.has_value());
    if (!leader) return;
    CHECK(WriteKeys(*nodes[0], kWrites, 8) == kWrites);
    StopAll(nodes);

    const std::size_t entries = LogFileEntries(0);
    const std::size_t snaps = SnapshotDirs(0);
    std::printf("1 node: %d writes; log file holds %zu entries; %zu snapshot dir(s)\n", kWrites, entries, snaps);
    CHECK(entries < 200);
    CHECK(snaps >= 1 && snaps <= 2);

    StartAll(nodes);
    CHECK(WaitForLeader(nodes).has_value());
    // A read after the new no-op commits: everything committed is applied.
    CHECK(CountMissingFromLeader(*nodes[0], kWrites) == 0);
    const auto applied = nodes[0]->Counters().entries_applied.load();
    std::printf("1 node: restart applied %llu entries\n", static_cast<unsigned long long>(applied));
    CHECK(applied < 200);
    StopAll(nodes);
    RemoveAll();
}

void test_dedup_table_survives_restart_from_snapshot() {
    kNodes = 1;
    kBasePort = 46501;
    RemoveAll();
    std::vector<std::unique_ptr<raft::RaftNode>> nodes;
    StartAll(nodes);
    CHECK(WaitForLeader(nodes).has_value());
    raft::RaftNode& n = *nodes[0];
    CHECK(n.ProposePutAndWait(77, 1, "dedup", "first", raft::Duration(3000)).committed);
    CHECK(n.ProposePutAndWait(77, 2, "dedup", "second", raft::Duration(3000)).committed);
    // Enough other writes that the two above are behind a snapshot AND out
    // of the log: the restart cannot learn client 77's sequence from replay.
    CHECK(WriteKeys(n, 4 * static_cast<int>(kThreshold + kKeep), 4) == 4 * static_cast<int>(kThreshold + kKeep));
    StopAll(nodes);
    CHECK(SnapshotDirs(0) >= 1);

    StartAll(nodes);
    CHECK(WaitForLeader(nodes).has_value());
    // A client retry of sequence 1, after sequence 2 took effect.
    CHECK(nodes[0]->ProposePutAndWait(77, 1, "dedup", "first", raft::Duration(3000)).committed);
    const auto r = nodes[0]->GetFromLeader("dedup", raft::Duration(3000));
    CHECK(r.status == raft::RaftNode::ReadStatus::kFound);
    std::printf("dedup: after the retry the key holds \"%s\"\n", r.value.c_str());
    CHECK(r.value == "second");
    StopAll(nodes);
    RemoveAll();
}

void test_three_nodes_logs_stay_short() {
    kNodes = 3;
    kBasePort = 46510;
    RemoveAll();
    constexpr int kWrites = 2000;
    std::vector<std::unique_ptr<raft::RaftNode>> nodes;
    StartAll(nodes);
    const auto leader = WaitForLeader(nodes);
    CHECK(leader.has_value());
    if (!leader) return;
    CHECK(WriteKeys(*nodes[*leader], kWrites, 8) == kWrites);
    // Followers apply (and so snapshot) once they hear the commit index.
    std::this_thread::sleep_for(300ms);
    StopAll(nodes);

    for (int id = 0; id < kNodes; ++id) {
        const std::size_t entries = LogFileEntries(id);
        std::printf("3 nodes: node %d log file holds %zu entries; %zu snapshot dir(s)\n", id, entries,
                    SnapshotDirs(id));
        CHECK(entries < 200);
    }

    StartAll(nodes);
    const auto leader2 = WaitForLeader(nodes);
    CHECK(leader2.has_value());
    if (leader2) {
        CHECK(CountMissingFromLeader(*nodes[*leader2], kWrites) == 0);
        for (int id = 0; id < kNodes; ++id) {
            const auto applied = nodes[id]->Counters().entries_applied.load();
            std::printf("3 nodes: node %d restart applied %llu entries\n", id,
                        static_cast<unsigned long long>(applied));
            CHECK(applied < 200);
        }
    }
    StopAll(nodes);
    RemoveAll();
}

std::optional<raft::LoadedSnapshot> Latest(int id) {
    return raft::SnapshotStore((fs::path(PathFor(id, ".kv")) / "snapshots").string(), false).LoadLatest();
}

// A leader applies entries that a majority of followers stored even if its
// own copy is not yet durable (M3b), so a crash can leave its log file
// ending BEFORE its newest snapshot. Restart must start the log after the
// snapshot, or new entries would get indexes the snapshot already covers.
void test_restart_with_log_ending_before_the_snapshot() {
    kNodes = 1;
    kBasePort = 46502;
    RemoveAll();
    std::vector<std::unique_ptr<raft::RaftNode>> nodes;
    StartAll(nodes);
    CHECK(WaitForLeader(nodes).has_value());
    CHECK(WriteKeys(*nodes[0], 300, 4) == 300);
    StopAll(nodes);

    const auto snap = Latest(0);
    CHECK(snap.has_value());
    if (!snap) return;
    const raft::LogIndex s = snap->meta.last_included_index;
    // Writes after the snapshot are only in the log, and cutting the log
    // loses them: this single node is the whole group. (In a real group the
    // cut can happen only to a leader whose followers hold those entries.)
    std::set<std::string> lost;
    {
        // Cut the log file back to end a few entries before the snapshot.
        raft::PersistedLogStore store(PathFor(0, ".log"));
        raft::Log log;
        std::vector<raft::LogEntry> entries;
        store.Replay([&](raft::Term t, const std::string& c) { entries.push_back({t, c}); });
        log.reset(store.base_index(), store.base_term());
        for (auto& e : entries) log.append(e.term, e.command);
        for (raft::LogIndex i = s + 1; i <= log.last_index(); ++i) {
            if (const auto cmd = raft::decode_command(log.at(i)->command)) lost.insert(cmd->key);
        }
        CHECK(log.base_index() + 5 < s);
        log.truncate_from(s - 4);
        CHECK(log.last_index() < s);
        CHECK(store.Rewrite(log));
    }

    std::printf("log ending before snapshot %llu: %zu write(s) after the snapshot lost with the cut\n",
                static_cast<unsigned long long>(s), lost.size());
    const auto missing_kept = [&](raft::RaftNode& n) {
        int missing = 0;
        for (int i = 0; i < 300; ++i) {
            if (lost.count(Key(i)) > 0) continue;
            const auto r = n.GetFromLeader(Key(i), raft::Duration(3000));
            if (r.status != raft::RaftNode::ReadStatus::kFound || r.value != Value(i)) ++missing;
        }
        return missing;
    };

    StartAll(nodes);
    CHECK(WaitForLeader(nodes).has_value());
    CHECK(missing_kept(*nodes[0]) == 0);
    CHECK(nodes[0]->ProposePutAndWait(5000, 1, "after", "cut", raft::Duration(3000)).committed);
    StopAll(nodes);
    {
        raft::PersistedLogStore store(PathFor(0, ".log"));
        store.Replay([](raft::Term, const std::string&) {});
        std::printf("log ending before snapshot %llu: after restart the log starts after %llu\n",
                    static_cast<unsigned long long>(s), static_cast<unsigned long long>(store.base_index()));
        CHECK(store.base_index() >= s);
    }
    // And again: the entry written after the cut is still there.
    StartAll(nodes);
    CHECK(WaitForLeader(nodes).has_value());
    const auto r = nodes[0]->GetFromLeader("after", raft::Duration(3000));
    CHECK(r.status == raft::RaftNode::ReadStatus::kFound && r.value == "cut");
    CHECK(missing_kept(*nodes[0]) == 0);
    StopAll(nodes);
    RemoveAll();
}

// A crash after a snapshot is durable but before the log is compacted
// leaves the whole log next to the snapshot. Restart applies only what
// follows the snapshot.
void test_restart_with_snapshot_and_uncompacted_log() {
    kNodes = 1;
    kBasePort = 46503;
    RemoveAll();
    std::vector<std::unique_ptr<raft::RaftNode>> nodes;
    StartAll(nodes);
    CHECK(WaitForLeader(nodes).has_value());
    CHECK(WriteKeys(*nodes[0], 300, 4) == 300);
    StopAll(nodes);
    const auto snap = Latest(0);
    CHECK(snap.has_value());
    if (!snap) return;
    {
        // Rebuild a full log file (base 0) that matches the real one where
        // they overlap: as if the compaction had never happened. The entries
        // before the real base are no-ops: their content is in the snapshot,
        // and restart must not apply them.
        raft::PersistedLogStore store(PathFor(0, ".log"));
        std::vector<raft::LogEntry> entries;
        store.Replay([&](raft::Term t, const std::string& c) { entries.push_back({t, c}); });
        raft::Log full;
        for (raft::LogIndex i = 1; i <= store.base_index(); ++i) full.append(store.base_term(), "NOOP");
        for (auto& e : entries) full.append(e.term, e.command);
        CHECK(store.Rewrite(full));
    }
    StartAll(nodes);
    CHECK(WaitForLeader(nodes).has_value());
    CHECK(CountMissingFromLeader(*nodes[0], 300) == 0);
    const auto applied = nodes[0]->Counters().entries_applied.load();
    std::printf("snapshot + uncompacted log: restart applied %llu entries\n", static_cast<unsigned long long>(applied));
    CHECK(applied < 200);
    StopAll(nodes);
    RemoveAll();
}

// The log may be compacted only once a snapshot covering it is durable.
// Here no snapshot can be written (`snapshots` is a plain file), so the
// log must keep every entry, and a restart must still have every write.
void test_failed_snapshots_never_compact_the_log() {
    kNodes = 1;
    kBasePort = 46504;
    RemoveAll();
    fs::create_directories(PathFor(0, ".kv"));
    std::ofstream(fs::path(PathFor(0, ".kv")) / "snapshots") << "not a directory";
    std::vector<std::unique_ptr<raft::RaftNode>> nodes;
    StartAll(nodes);
    CHECK(WaitForLeader(nodes).has_value());
    CHECK(WriteKeys(*nodes[0], 300, 4) == 300);
    CHECK(nodes[0]->Counters().snapshots_taken.load() == 0);
    StopAll(nodes);
    {
        raft::PersistedLogStore store(PathFor(0, ".log"));
        const std::size_t entries = store.Replay([](raft::Term, const std::string&) {});
        std::printf("snapshots failing: log base %llu, %zu entries\n",
                    static_cast<unsigned long long>(store.base_index()), entries);
        CHECK(store.base_index() == 0);
        CHECK(entries >= 300);
    }
    StartAll(nodes);
    CHECK(WaitForLeader(nodes).has_value());
    CHECK(CountMissingFromLeader(*nodes[0], 300) == 0);
    StopAll(nodes);
    RemoveAll();
}

}  // namespace

int main() {
    // Plain fsync (M4): this test is about what the log holds, not the drive.
    ::setenv("KV_FSYNC_MODE", "plain", 1);
    test_single_node_log_stays_short_and_restart_is_short();
    test_dedup_table_survives_restart_from_snapshot();
    test_three_nodes_logs_stay_short();
    test_restart_with_log_ending_before_the_snapshot();
    test_restart_with_snapshot_and_uncompacted_log();
    test_failed_snapshots_never_compact_the_log();
    if (g_failures == 0) {
        std::printf("log_growth_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "log_growth_test: %d check(s) failed\n", g_failures);
    return 1;
}
