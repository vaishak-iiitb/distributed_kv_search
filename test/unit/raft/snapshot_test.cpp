// Phase 5 (M5): snapshot files, the engine checkpoint, and the pure core's
// handling of a log that starts after a snapshot.

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <vector>

#include "raft/fake_cluster.h"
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

// --- pure core: InstallSnapshot -------------------------------------------

RaftState LeaderWithBase(LogIndex log_len, LogIndex base) {
    RaftState s;
    s.self_id = 0;
    s.role = Role::kLeader;
    s.current_term = 3;
    s.known_cluster_size = 3;
    for (LogIndex i = 1; i <= log_len; ++i) s.log.append(i <= 4 ? 2 : 3, "e" + std::to_string(i));
    s.commit_index = log_len;
    s.last_applied = log_len;
    s.log.compact_through(base);
    return s;
}

void test_leader_needs_snapshot_when_next_is_compacted() {
    RaftState s = LeaderWithBase(10, 6);
    s.next_index[1] = 3;  // behind the base
    s.match_index[1] = 2;
    s.next_index[2] = 11;
    s.match_index[2] = 10;
    const ProposeResult p = propose(s, "e11");
    CHECK(p.to_send.snapshot_needed.size() == 1 && p.to_send.snapshot_needed[0] == 1);
    bool append_to_1 = false;
    for (const auto& m : p.to_send.messages) append_to_1 = append_to_1 || m.to == 1;
    CHECK(!append_to_1);
    CHECK(s.in_flight.count(1) == 0);

    // A rejection that backs next down to the base asks for one too.
    s.next_index[1] = 7;
    AppendEntriesResponse no;
    no.term = 3;
    const HandleResult r = handle(s, 1, Received<AppendEntriesResponse>{no}, 3);
    CHECK(s.next_index[1] == 6);
    CHECK(r.snapshot_needed.size() == 1 && r.messages.empty());
    // next = base + 1 is fine: prev is the base, whose term is known.
    s.next_index[1] = 8;
    const HandleResult r2 = handle(s, 1, Received<AppendEntriesResponse>{no}, 3);
    CHECK(s.next_index[1] == 7 && r2.snapshot_needed.empty() && r2.messages.size() == 1);
}

InstallSnapshotRequest Chunk(Term term, LogIndex index, Term index_term) {
    InstallSnapshotRequest r;
    r.term = term;
    r.leader_id = 0;
    r.last_included_index = index;
    r.last_included_term = index_term;
    r.seq = 4;
    r.file_name = "MANIFEST";
    r.done_all = true;
    return r;
}

void test_follower_rejects_snapshot_from_old_term() {
    RaftState s;
    s.self_id = 1;
    s.current_term = 5;
    const HandleResult r = handle(s, 0, Received<InstallSnapshotRequest>{Chunk(4, 10, 4)}, 3);
    CHECK(!r.snapshot_chunk_accepted);
    CHECK(r.messages.size() == 1);
    const auto* resp = r.messages.empty() ? nullptr : std::get_if<InstallSnapshotResponse>(&r.messages[0].message);
    CHECK(resp != nullptr && resp->term == 5 && !resp->installed && resp->seq == 4);

    RaftState c;  // a candidate in the same term steps down and accepts
    c.self_id = 1;
    c.current_term = 4;
    c.role = Role::kCandidate;
    const HandleResult r2 = handle(c, 0, Received<InstallSnapshotRequest>{Chunk(4, 10, 4)}, 3);
    CHECK(r2.snapshot_chunk_accepted && c.role == Role::kFollower);
}

void test_install_snapshot_keeps_a_matching_suffix() {
    RaftState s;
    for (int i = 1; i <= 10; ++i) s.log.append(i <= 6 ? 2 : 3, "e" + std::to_string(i));
    s.commit_index = 3;
    s.last_applied = 3;
    CHECK(install_snapshot(s, 6, 2));
    CHECK(s.log.base_index() == 6 && s.log.last_index() == 10);
    CHECK(s.commit_index == 6 && s.last_applied == 6);
}

void test_install_snapshot_drops_a_conflicting_log() {
    RaftState s;
    for (int i = 1; i <= 10; ++i) s.log.append(2, "e" + std::to_string(i));
    s.commit_index = 3;
    s.last_applied = 3;
    CHECK(install_snapshot(s, 8, 5));  // entry 8 has term 2, not 5
    CHECK(s.log.base_index() == 8 && s.log.last_index() == 8 && s.log.last_term() == 5);
    RaftState t;  // and a log that is too short
    t.log.append(1, "a");
    CHECK(install_snapshot(t, 20, 4));
    CHECK(t.log.base_index() == 20 && t.log.last_index() == 20 && t.commit_index == 20);
}

void test_install_snapshot_ignores_an_old_one() {
    RaftState s;
    for (int i = 1; i <= 10; ++i) s.log.append(2, "e" + std::to_string(i));
    s.commit_index = 9;
    s.last_applied = 9;
    CHECK(!install_snapshot(s, 9, 2));
    CHECK(!install_snapshot(s, 4, 2));
    CHECK(s.log.base_index() == 0 && s.log.last_index() == 10 && s.commit_index == 9);
}

void test_installed_reply_moves_the_leader_on() {
    RaftState s = LeaderWithBase(10, 6);
    s.next_index[1] = 3;
    s.match_index[1] = 2;
    s.next_index[2] = 11;
    s.match_index[2] = 10;
    InstallSnapshotResponse resp;
    resp.term = 3;
    resp.last_included_index = 6;
    resp.installed = false;  // a chunk, not the end: the core does nothing
    HandleResult r = handle(s, 1, Received<InstallSnapshotResponse>{resp}, 3);
    CHECK(s.match_index[1] == 2 && r.messages.empty());
    resp.installed = true;
    r = handle(s, 1, Received<InstallSnapshotResponse>{resp}, 3);
    CHECK(s.match_index[1] == 6 && s.next_index[1] == 7);
    CHECK(r.messages.size() == 1);  // entries 7..10 follow at once
    if (r.messages.size() == 1) {
        const auto* ae = std::get_if<AppendEntriesRequest>(&r.messages[0].message);
        CHECK(ae != nullptr && ae->prev_log_index == 6 && ae->prev_log_term == 3 && ae->entries.size() == 4);
    }
    // A reply from a later term deposes the leader.
    resp.term = 9;
    handle(s, 1, Received<InstallSnapshotResponse>{resp}, 3);
    CHECK(s.role == Role::kFollower && s.current_term == 9);
}

// --- FakeCluster: random runs with compaction and installs -------------------

// What RaftNode sends as a heartbeat: a batch from next_index, or, to a peer
// that needs a snapshot, an empty request at index 0 plus the snapshot again
// (RaftNode resends a snapshot chunk that goes unanswered).
void Heartbeats(FakeCluster& cluster, NodeId leader) {
    const RaftState& L = cluster.node(leader);
    for (NodeId peer = 0; peer < cluster.node_count(); ++peer) {
        if (peer == leader) continue;
        const auto it = L.next_index.find(peer);
        const LogIndex next = it == L.next_index.end() ? L.log.last_index() + 1 : it->second;
        if (next <= L.log.base_index()) {
            AppendEntriesRequest hb;
            hb.term = L.current_term;
            hb.leader_id = leader;
            hb.leader_commit = L.commit_index;
            cluster.inject(peer, leader, Received<AppendEntriesRequest>{hb});
            InstallSnapshotRequest snap = Chunk(L.current_term, L.log.base_index(), L.log.base_term());
            snap.leader_id = leader;
            cluster.inject(peer, leader, Received<InstallSnapshotRequest>{snap});
        } else {
            cluster.inject(peer, leader, Received<AppendEntriesRequest>{build_append_entries(L, next)});
        }
    }
}

std::optional<NodeId> Leader(const FakeCluster& c) {
    std::optional<NodeId> best;
    for (NodeId n = 0; n < c.node_count(); ++n) {
        if (c.node(n).role == Role::kLeader && (!best || c.node(n).current_term > c.node(*best).current_term)) best = n;
    }
    return best;
}

// Every committed entry, once seen at an index, is the same entry forever,
// on every node (State Machine Safety).
struct CommittedHistory {
    std::map<LogIndex, LogEntry> seen;
    bool ok = true;
    void Observe(const FakeCluster& c) {
        for (NodeId n = 0; n < c.node_count(); ++n) {
            const RaftState& s = c.node(n);
            for (LogIndex i = s.log.base_index() + 1; i <= s.commit_index; ++i) {
                const auto e = s.log.at(i);
                if (!e) continue;
                const auto [it, inserted] = seen.emplace(i, *e);
                if (!inserted && !(it->second == *e)) ok = false;
            }
        }
    }
};

void test_random_runs_with_compaction_and_installs() {
    constexpr int kSeeds = 300;
    int converged = 0, safe = 0;
    std::size_t installs = 0;
    for (int seed = 1; seed <= kSeeds; ++seed) {
        FakeCluster cluster(5, static_cast<std::uint64_t>(seed));
        std::mt19937_64 rng(static_cast<std::uint64_t>(seed) * 104729);
        CommittedHistory history;
        cluster.inject(0, 0, ElectionTimeout{});
        cluster.drain_random();
        int proposed = 0;
        for (int round = 0; round < 60; ++round) {
            const auto leader = Leader(cluster);
            if (leader) {
                const int burst = static_cast<int>(rng() % 5);
                for (int i = 0; i < burst; ++i) {
                    cluster.propose(*leader, "s" + std::to_string(seed) + "-" + std::to_string(proposed++));
                }
            }
            const int ticks = static_cast<int>(rng() % 15);
            for (int t = 0; t < ticks && cluster.tick_random(); ++t) {
            }
            if (rng() % 4 == 0) cluster.drop_one([](const InFlight&) { return true; });
            if (rng() % 3 == 0) {  // a node snapshots and drops most of its log
                const NodeId n = static_cast<NodeId>(rng() % 5);
                const LogIndex applied = cluster.node(n).last_applied;
                cluster.compact(n, applied > 2 ? applied - rng() % 3 : 0);
            }
            if (leader && rng() % 3 == 0) Heartbeats(cluster, *leader);
            if (rng() % 15 == 0) {  // an election somewhere
                const NodeId n = static_cast<NodeId>(rng() % 5);
                cluster.inject(n, n, ElectionTimeout{});
            }
            history.Observe(cluster);
        }
        // Faults stop; the leader (electing one if needed) finishes the job.
        for (int i = 0; i < 10; ++i) {
            cluster.drain_random(100000);
            if (!Leader(cluster)) cluster.inject(static_cast<NodeId>(i % 5), static_cast<NodeId>(i % 5), ElectionTimeout{});
            cluster.drain_random(100000);
            if (const auto l = Leader(cluster)) {
                cluster.propose(*l, "final-" + std::to_string(i));  // an entry of its term commits the rest
                cluster.drain_random(100000);
                Heartbeats(cluster, *l);
            }
            history.Observe(cluster);
        }
        cluster.drain_random(100000);
        if (const auto l = Leader(cluster)) Heartbeats(cluster, *l);
        cluster.drain_random(100000);
        history.Observe(cluster);

        const auto l = Leader(cluster);
        bool ok = l.has_value() && has_single_leader_for_latest_term(cluster);
        for (NodeId n = 0; ok && n < 5; ++n) {
            ok = logs_equal(cluster.node(*l), cluster.node(n)) &&
                 cluster.node(n).commit_index == cluster.node(*l).log.last_index();
        }
        if (!ok) {
            std::fprintf(stderr, "seed %d did not converge (leader %d, single %d)\n", seed,
                         l ? static_cast<int>(*l) : -1, static_cast<int>(has_single_leader_for_latest_term(cluster)));
            for (NodeId n = 0; n < 5; ++n) {
                const RaftState& x = cluster.node(n);
                const auto ni = l ? cluster.node(*l).next_index.find(n) : cluster.node(0).next_index.end();
                std::fprintf(stderr, "  node %u role %d term %llu base %llu last %llu commit %llu next@leader %lld match@leader %lld inflight %d\n", n,
                             static_cast<int>(x.role), (unsigned long long)x.current_term, (unsigned long long)x.log.base_index(),
                             (unsigned long long)x.log.last_index(), (unsigned long long)x.commit_index,
                             l && ni != cluster.node(*l).next_index.end() ? (long long)ni->second : -1LL,
                             l && cluster.node(*l).match_index.count(n) ? (long long)cluster.node(*l).match_index.at(n) : -1LL,
                             l ? (int)cluster.node(*l).in_flight.count(n) : -1);
            }
        }
        if (!history.ok) std::fprintf(stderr, "seed %d: a committed entry changed\n", seed);
        CHECK(ok);
        CHECK(history.ok);
        converged += ok ? 1 : 0;
        safe += history.ok ? 1 : 0;
        installs += cluster.snapshots_installed();
    }
    std::printf("random runs with compaction: %d of %d converged, %d of %d safe, %zu snapshot installs\n",
                converged, kSeeds, safe, kSeeds, installs);
    CHECK(installs > 0);  // the runs did exercise InstallSnapshot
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
    test_leader_needs_snapshot_when_next_is_compacted();
    test_follower_rejects_snapshot_from_old_term();
    test_install_snapshot_keeps_a_matching_suffix();
    test_install_snapshot_drops_a_conflicting_log();
    test_install_snapshot_ignores_an_old_one();
    test_installed_reply_moves_the_leader_on();
    test_random_runs_with_compaction_and_installs();
    std::error_code ec;
    fs::remove_all(kRoot, ec);
    if (g_failures == 0) {
        std::printf("snapshot_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "snapshot_test: %d check(s) failed\n", g_failures);
    return 1;
}
