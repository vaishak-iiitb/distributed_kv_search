#include "raft/persistence.h"
#include "storage/file_sync.h"

#include <cstdio>
#include <filesystem>
#include <mutex>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

namespace {

int g_failures = 0;

#define CHECK(cond)                                                          \
    do {                                                                     \
        if (!(cond)) {                                                       \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__,      \
                         __LINE__, #cond);                                   \
            ++g_failures;                                                    \
        }                                                                    \
    } while (0)

void remove_if_exists(const std::string& path) { std::remove(path.c_str()); }

// ---------------------------------------------------------------------------
// TermVoteStore
// ---------------------------------------------------------------------------

void test_term_vote_missing_file_returns_nullopt() {
    const std::string path = "persistence_test_state_missing.bin";
    remove_if_exists(path);

    raft::TermVoteStore store(path);
    CHECK(!store.Load().has_value());
}

void test_term_vote_round_trip_with_vote() {
    const std::string path = "persistence_test_state_1.bin";
    remove_if_exists(path);

    raft::TermVoteStore store(path);
    raft::PersistedTermVote saved;
    saved.current_term = 7;
    saved.voted_for = 3;
    CHECK(store.Save(saved));

    const auto loaded = store.Load();
    CHECK(loaded.has_value());
    CHECK(loaded->current_term == 7);
    CHECK(loaded->voted_for.has_value() && *loaded->voted_for == 3);

    remove_if_exists(path);
}

void test_term_vote_round_trip_no_vote() {
    const std::string path = "persistence_test_state_2.bin";
    remove_if_exists(path);

    raft::TermVoteStore store(path);
    raft::PersistedTermVote saved;
    saved.current_term = 4;
    saved.voted_for = std::nullopt;
    CHECK(store.Save(saved));

    const auto loaded = store.Load();
    CHECK(loaded.has_value());
    CHECK(loaded->current_term == 4);
    CHECK(!loaded->voted_for.has_value());

    remove_if_exists(path);
}

void test_term_vote_overwrite_replaces_previous_value() {
    const std::string path = "persistence_test_state_3.bin";
    remove_if_exists(path);

    raft::TermVoteStore store(path);
    CHECK(store.Save({5, 1}));
    CHECK(store.Save({9, std::nullopt}));  // overwrite, not append

    const auto loaded = store.Load();
    CHECK(loaded.has_value());
    CHECK(loaded->current_term == 9);      // the SECOND save, not the first
    CHECK(!loaded->voted_for.has_value());

    remove_if_exists(path);
}

void test_term_vote_no_stale_temp_file_left_behind() {
    const std::string path = "persistence_test_state_4.bin";
    const std::string tmp_path = path + ".tmp";
    remove_if_exists(path);
    remove_if_exists(tmp_path);

    raft::TermVoteStore store(path);
    CHECK(store.Save({1, std::nullopt}));

    std::ifstream tmp_check(tmp_path);
    CHECK(!tmp_check.is_open());  // rename() should have consumed the temp file

    remove_if_exists(path);
}

// ---------------------------------------------------------------------------
// PersistedLogStore
// ---------------------------------------------------------------------------

void test_log_store_replay_on_missing_file_returns_zero() {
    const std::string path = "persistence_test_log_missing.bin";
    remove_if_exists(path);

    raft::PersistedLogStore store(path);
    const std::size_t count = store.Replay([](raft::Term, const std::string&) {});
    CHECK(count == 0);
}

void test_log_store_round_trip_multiple_entries() {
    const std::string path = "persistence_test_log_1.bin";
    remove_if_exists(path);

    raft::PersistedLogStore store(path);
    CHECK(store.Append(1, "PUT a 1"));
    CHECK(store.Append(1, "PUT b 2"));
    CHECK(store.Append(2, "DEL a"));

    std::vector<std::pair<raft::Term, std::string>> replayed;
    const std::size_t count = store.Replay(
        [&](raft::Term t, const std::string& c) { replayed.emplace_back(t, c); });

    CHECK(count == 3);
    CHECK(replayed.size() == 3);
    CHECK(replayed[0].first == 1 && replayed[0].second == "PUT a 1");
    CHECK(replayed[1].first == 1 && replayed[1].second == "PUT b 2");
    CHECK(replayed[2].first == 2 && replayed[2].second == "DEL a");

    remove_if_exists(path);
}

void test_log_store_binary_and_empty_commands_round_trip() {
    const std::string path = "persistence_test_log_2.bin";
    remove_if_exists(path);

    raft::PersistedLogStore store(path);
    CHECK(store.Append(1, std::string("a\0b", 3)));  // embedded NUL
    CHECK(store.Append(1, ""));                        // empty command

    std::vector<std::string> replayed;
    store.Replay([&](raft::Term, const std::string& c) { replayed.push_back(c); });

    CHECK(replayed.size() == 2);
    CHECK(replayed[0].size() == 3);
    CHECK(replayed[1].empty());

    remove_if_exists(path);
}

// Simulates a crash mid-write of a third record: two full, valid entries,
// then a handful of raw bytes representing an incomplete header. Replay
// must recover exactly the two complete entries and stop — not error out
// (design notes §2.3).
void test_log_store_replay_stops_at_truncated_tail() {
    const std::string path = "persistence_test_log_3.bin";
    remove_if_exists(path);

    raft::PersistedLogStore store(path);
    CHECK(store.Append(1, "cmd1"));
    CHECK(store.Append(1, "cmd2"));

    {
        std::ofstream raw(path, std::ios::binary | std::ios::app);
        // 5 raw bytes: less than a full checksum+term header (12 bytes),
        // simulating a write cut off partway through record 3.
        const char garbage[5] = {1, 2, 3, 4, 5};
        raw.write(garbage, sizeof(garbage));
    }

    std::vector<std::string> replayed;
    const std::size_t count =
        store.Replay([&](raft::Term, const std::string& c) { replayed.push_back(c); });

    CHECK(count == 2);
    CHECK(replayed.size() == 2);
    CHECK(replayed[0] == "cmd1");
    CHECK(replayed[1] == "cmd2");

    remove_if_exists(path);
}

// Corrupts record 2's command bytes directly on disk (not via Append) —
// record 1 must still replay successfully; replay must stop AT record 2,
// not skip past it and resync on record 3. Proves the checksum is
// actually load-bearing, not just written and never checked.
void test_log_store_replay_stops_at_corrupted_record() {
    const std::string path = "persistence_test_log_4.bin";
    remove_if_exists(path);

    raft::PersistedLogStore store(path);
    CHECK(store.Append(1, "cmd1"));
    CHECK(store.Append(1, "cmd2"));
    CHECK(store.Append(1, "cmd3"));

    // Record 1 is exactly 4(checksum) + 8(term) + 4(len) + 4("cmd1") = 20
    // bytes. Flip one byte inside record 2's command area (offset 20 +
    // 12 = 32, i.e. the first byte of "cmd2"'s text).
    {
        std::fstream raw(path, std::ios::binary | std::ios::in | std::ios::out);
        raw.seekp(32);
        raw.put(static_cast<char>(0xFF));
    }

    std::vector<std::string> replayed;
    const std::size_t count =
        store.Replay([&](raft::Term, const std::string& c) { replayed.push_back(c); });

    CHECK(count == 1);              // only record 1 survives
    CHECK(replayed.size() == 1);
    CHECK(replayed[0] == "cmd1");   // record 3's valid bytes are never
                                    // reached — replay stops, doesn't resync

    remove_if_exists(path);
}
void test_log_store_rewrite_replaces_contents() {
    const std::string path = "persistence_test_log_rewrite.bin";
    remove_if_exists(path);

    raft::PersistedLogStore store(path);
    store.Append(1, "old1");
    store.Append(1, "old2");
    store.Append(1, "old3");

    raft::Log replacement;
    replacement.append(2, "new1");
    replacement.append(2, "new2");

    CHECK(store.Rewrite(replacement));

    std::vector<std::string> replayed;
    const std::size_t count =
        store.Replay([&](raft::Term, const std::string& c) { replayed.push_back(c); });

    CHECK(count == 2);  // old3 entry is gone, not just the diff
    CHECK(replayed.size() == 2);
    CHECK(replayed[0] == "new1");
    CHECK(replayed[1] == "new2");

    remove_if_exists(path);
}

void test_log_store_rewrite_of_empty_log_empties_file() {
    const std::string path = "persistence_test_log_rewrite_empty.bin";
    remove_if_exists(path);

    raft::PersistedLogStore store(path);
    store.Append(1, "will_be_removed");

    raft::Log empty_log;
    CHECK(store.Rewrite(empty_log));

    const std::size_t count = store.Replay([](raft::Term, const std::string&) {});
    CHECK(count == 0);

    remove_if_exists(path);
}

}  // namespace

// Phase 5 (Bug I). A crash in the middle of an append leaves a torn record at
// the end of the file. Replay stops before it, as it should. But the store
// used to APPEND new records after the torn bytes, so on the NEXT restart
// Replay stopped at the same torn record again, and every record written
// since the first restart was unreadable, though each was fsync'd and (on a
// follower) acknowledged. The store must cut the torn tail off before
// appending after a replay.
void test_log_store_appends_after_torn_tail_survive_restart() {
    const std::string path = "persistence_test_log_torn.bin";
    remove_if_exists(path);
    {
        raft::PersistedLogStore store(path);
        CHECK(store.Append(1, "cmd1"));
        CHECK(store.Append(1, "cmd2"));
    }
    {
        std::ofstream raw(path, std::ios::binary | std::ios::app);
        const char garbage[5] = {1, 2, 3, 4, 5};  // a record cut off mid-header
        raw.write(garbage, sizeof(garbage));
    }
    {
        // "Restart": replay, then keep going.
        raft::PersistedLogStore store(path);
        CHECK(store.Replay([](raft::Term, const std::string&) {}) == 2);
        CHECK(store.Append(2, "cmd3"));
        CHECK(store.Append(2, "cmd4"));
    }
    {
        // Second restart: all four records must be readable.
        raft::PersistedLogStore store(path);
        std::vector<std::string> replayed;
        const std::size_t count =
            store.Replay([&](raft::Term, const std::string& c) { replayed.push_back(c); });
        CHECK(count == 4);
        CHECK(replayed.size() == 4 && replayed[2] == "cmd3" && replayed[3] == "cmd4");
    }
    remove_if_exists(path);
}

// M3b: AppendBatch writes several records with one write(). A crash can
// cut that write anywhere; replay must keep the whole records before the
// cut and drop the rest (each record has its own checksum).
void test_log_store_batch_cut_mid_batch_replays_prefix() {
    const std::string path = "persistence_test_log_batch_cut.bin";
    remove_if_exists(path);
    {
        raft::PersistedLogStore store(path);
        CHECK(store.AppendBatch({{1, "first"}, {1, "second"}, {1, "third"}}, /*sync=*/true));
        CHECK(store.written_records() == 3 && store.durable_records() == 3);
    }
    // Record = 4 (checksum) + 8 (term) + 4 (length) + command bytes.
    const std::uintmax_t first = 16 + 5;
    const std::uintmax_t second = 16 + 6;
    CHECK(std::filesystem::file_size(path) == first + second + 16 + 5);
    std::filesystem::resize_file(path, first + second / 2);  // the cut lands inside "second"
    {
        raft::PersistedLogStore store(path);
        std::vector<std::string> replayed;
        CHECK(store.Replay([&](raft::Term, const std::string& c) { replayed.push_back(c); }) == 1);
        CHECK(replayed.size() == 1 && replayed[0] == "first");
        CHECK(store.AppendBatch({{2, "after"}}, /*sync=*/true));
    }
    {
        raft::PersistedLogStore store(path);
        std::vector<std::string> replayed;
        CHECK(store.Replay([&](raft::Term, const std::string& c) { replayed.push_back(c); }) == 2);
        CHECK(replayed.size() == 2 && replayed[1] == "after");
    }
    remove_if_exists(path);
}

// M3b: records written with sync == false are not durable until
// SyncAppended, and concurrent SyncAppended callers all return with their
// records durable (sharing fsyncs where they overlap).
void test_log_store_sync_appended_makes_written_records_durable() {
    const std::string path = "persistence_test_log_sync_appended.bin";
    remove_if_exists(path);
    {
        raft::NodeCounters counters;
        raft::PersistedLogStore store(path);
        store.SetCounters(&counters);
        CHECK(store.AppendBatch({{1, "a"}, {1, "b"}}, /*sync=*/false));
        CHECK(store.written_records() == 2);
        CHECK(store.durable_records() == 0);
        CHECK(counters.fsyncs.load() == 0);
        CHECK(store.SyncAppended());
        CHECK(store.durable_records() == 2);
        CHECK(counters.fsyncs.load() == 1);
        CHECK(store.SyncAppended());  // nothing new: no fsync
        CHECK(counters.fsyncs.load() == 1);

        // Appends are serialised by the caller (the node's mutex); syncs are not.
        std::mutex append_mutex;
        std::vector<std::thread> threads;
        for (int t = 0; t < 8; ++t) {
            threads.emplace_back([&, t] {
                for (int i = 0; i < 25; ++i) {
                    {
                        std::lock_guard<std::mutex> lock(append_mutex);
                        CHECK(store.AppendBatch({{1, std::to_string(t) + ":" + std::to_string(i)}}, false));
                    }
                    CHECK(store.SyncAppended());
                }
            });
        }
        for (auto& th : threads) th.join();
        CHECK(store.written_records() == 202);
        CHECK(store.durable_records() == 202);
        CHECK(counters.fsyncs.load() <= 201);
    }
    {
        raft::PersistedLogStore store(path);
        CHECK(store.Replay([](raft::Term, const std::string&) {}) == 202);
    }
    remove_if_exists(path);
}

// M4: a rename or a newly created file is followed by a sync of its
// directory; appending to an existing file is not.
void test_directory_synced_after_create_and_rename() {
    auto dirs = [] { return filesync::counts().dir_syncs.load(); };
    const std::string state_path = "persistence_test_dirsync.state";
    const std::string log_path = "persistence_test_dirsync.log";
    remove_if_exists(state_path);
    remove_if_exists(log_path);

    raft::TermVoteStore votes(state_path);
    auto d0 = dirs();
    CHECK(votes.Save(raft::PersistedTermVote{3, 1}));  // write temp, fsync, rename
    CHECK(dirs() - d0 == 1);

    {
        raft::PersistedLogStore store(log_path);
        d0 = dirs();
        CHECK(store.Append(1, "first"));  // creates the file
        CHECK(dirs() - d0 == 1);
        d0 = dirs();
        CHECK(store.Append(1, "second"));  // existing file
        CHECK(dirs() - d0 == 0);

        raft::Log log;
        log.append(1, "first");
        d0 = dirs();
        CHECK(store.Rewrite(log));  // temp file + rename
        CHECK(dirs() - d0 == 1);
    }
    {
        raft::PersistedLogStore reopened(log_path);
        CHECK(reopened.Replay([](raft::Term, const std::string&) {}) == 1);
        d0 = dirs();
        CHECK(reopened.Append(1, "again"));  // the file exists: no directory sync
        CHECK(dirs() - d0 == 0);
    }
    remove_if_exists(state_path);
    remove_if_exists(log_path);
}

// Phase 5 (M5): a log file that starts after a snapshot.
void test_log_store_rewrite_with_base_round_trips() {
    const std::string path = "persistence_test_log_base.bin";
    remove_if_exists(path);
    raft::Log log;
    for (int i = 1; i <= 10; ++i) log.append(static_cast<raft::Term>(i <= 6 ? 2 : 3), "e" + std::to_string(i));
    log.compact_through(6);
    {
        raft::PersistedLogStore store(path);
        CHECK(store.Rewrite(log));
        CHECK(store.base_index() == 6);
        CHECK(store.durable_records() == 4);
        CHECK(store.durable_index() == 10);
        // Appends continue after the rewritten tail.
        CHECK(store.Append(3, "e11"));
        CHECK(store.durable_index() == 11);
    }
    raft::PersistedLogStore reopened(path);
    std::vector<std::string> replayed;
    const std::size_t count = reopened.Replay([&](raft::Term, const std::string& c) { replayed.push_back(c); });
    CHECK(count == 5);
    CHECK(reopened.base_index() == 6);
    CHECK(reopened.base_term() == 2);
    CHECK(reopened.durable_index() == 11);
    CHECK(replayed.size() == 5 && replayed.front() == "e7" && replayed.back() == "e11");
    remove_if_exists(path);
}

void test_log_store_base_only_file() {
    const std::string path = "persistence_test_log_base_only.bin";
    remove_if_exists(path);
    raft::Log log;
    log.reset(500, 9);
    {
        raft::PersistedLogStore store(path);
        CHECK(store.Rewrite(log));
    }
    raft::PersistedLogStore reopened(path);
    CHECK(reopened.Replay([](raft::Term, const std::string&) {}) == 0);
    CHECK(reopened.base_index() == 500);
    CHECK(reopened.base_term() == 9);
    CHECK(reopened.Append(10, "after"));
    raft::PersistedLogStore again(path);
    std::vector<std::string> replayed;
    CHECK(again.Replay([&](raft::Term, const std::string& c) { replayed.push_back(c); }) == 1);
    CHECK(again.base_index() == 500 && replayed.size() == 1 && replayed[0] == "after");
    remove_if_exists(path);
}

void test_log_store_without_header_starts_at_one() {
    // A file written before M5 (or never compacted) has no header.
    const std::string path = "persistence_test_log_no_base.bin";
    remove_if_exists(path);
    {
        raft::PersistedLogStore store(path);
        CHECK(store.Append(1, "a"));
        CHECK(store.Append(1, "b"));
    }
    raft::PersistedLogStore reopened(path);
    CHECK(reopened.Replay([](raft::Term, const std::string&) {}) == 2);
    CHECK(reopened.base_index() == 0);
    CHECK(reopened.durable_index() == 2);
    remove_if_exists(path);
}

int main() {
    test_term_vote_missing_file_returns_nullopt();
    test_term_vote_round_trip_with_vote();
    test_term_vote_round_trip_no_vote();
    test_term_vote_overwrite_replaces_previous_value();
    test_term_vote_no_stale_temp_file_left_behind();

    test_log_store_replay_on_missing_file_returns_zero();
    test_log_store_round_trip_multiple_entries();
    test_log_store_binary_and_empty_commands_round_trip();
    test_log_store_replay_stops_at_truncated_tail();
    test_log_store_replay_stops_at_corrupted_record();
    test_log_store_rewrite_replaces_contents();
    test_log_store_rewrite_of_empty_log_empties_file();
    test_log_store_appends_after_torn_tail_survive_restart();
    test_log_store_batch_cut_mid_batch_replays_prefix();
    test_log_store_sync_appended_makes_written_records_durable();
    test_directory_synced_after_create_and_rename();
    test_log_store_rewrite_with_base_round_trips();
    test_log_store_base_only_file();
    test_log_store_without_header_starts_at_one();

    if (g_failures == 0) {
        std::printf("persistence_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "persistence_test: %d check(s) failed\n", g_failures);
    return 1;
}