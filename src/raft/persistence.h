#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <vector>
#include <optional>
#include <string>

#include "raft/log.h"
#include "raft/node_counters.h"
#include "raft/rpc.h"

namespace raft {

// False when KV_UNSAFE_NO_FSYNC=1 (benchmark ablation): Raft state, log and
// snapshots are then never synced.
bool RaftFsyncEnabled();

struct PersistedTermVote {
    Term current_term = 0;
    std::optional<NodeId> voted_for;
};

class TermVoteStore {
public:
    explicit TermVoteStore(std::string path);
    bool Save(const PersistedTermVote& state);
    std::optional<PersistedTermVote> Load() const;

    // Phase 5 (M3a): where to count fsyncs. Null (the default) counts nothing.
    void SetCounters(NodeCounters* counters) { counters_ = counters; }

private:
    std::string path_;
    NodeCounters* counters_ = nullptr;
};

class PersistedLogStore {
public:
    explicit PersistedLogStore(std::string path);
    ~PersistedLogStore();

    PersistedLogStore(const PersistedLogStore&) = delete;
    PersistedLogStore& operator=(const PersistedLogStore&) = delete;

    // Appends one record and fsyncs it. Same as AppendBatch({entry}, true).
    bool Append(Term term, const std::string& command);

    // Phase 5 (M3b, group commit). Appends every entry with ONE write() and,
    // if `sync`, ONE fsync. With sync == false the records are written (to
    // the OS) but not yet durable; SyncAppended() makes them durable later.
    // Calls to Append/AppendBatch/Rewrite must not overlap each other (the
    // node calls them under its own mutex); SyncAppended may overlap them.
    bool AppendBatch(const std::vector<LogEntry>& entries, bool sync);

    // Phase 5 (M3b). fsyncs every record appended so far. Safe to call from
    // any thread without the node's mutex, concurrently with appends: one
    // fsync covers every record written before it started, so concurrent
    // callers share fsyncs (group commit). Returns false if fsync failed.
    bool SyncAppended();

    // Records appended to the file / known durable (fsync'd), after the
    // base (M5). base_index() + a count is the index of the last such entry.
    std::uint64_t written_records() const { return written_.load(); }
    std::uint64_t durable_records() const { return durable_.load(); }
    LogIndex durable_index() const { return base_index_.load() + durable_.load(); }

    // M5: where the file's log starts, as of the last Replay or Rewrite
    // (0 = index 1, a log never compacted).
    LogIndex base_index() const { return base_index_.load(); }
    Term base_term() const { return base_term_.load(); }

    // Calls `callback` for each entry after the base, in order, and returns
    // how many. Sets base_index()/base_term() from the file's header.
    std::size_t Replay(
        const std::function<void(Term, const std::string&)>& callback) const;

    // Step 6: fully rewrites the on-disk log to match `log` (M5: from its
    // base, with the header record when the base is not 0), using the
    // same temp-file-then-atomic-rename pattern as TermVoteStore::Save.
    // Needed because an append-only file can't express a truncated
    // suffix any other way — see design notes §3.3 for the cost
    // tradeoff. Returns false on any I/O failure.
    bool Rewrite(const Log& log);

    // Phase 5 (M3a): where to count fsyncs and records. Null counts nothing.
    void SetCounters(NodeCounters* counters) { counters_ = counters; }

private:
    static std::uint32_t Checksum(Term term, const std::string& command);
    void CountFsync() const;
    bool OpenLocked();  // file_mutex_ held

    std::string path_;
    NodeCounters* counters_ = nullptr;

    // M3b. fd_ is opened lazily for appending and reopened by Rewrite.
    // file_mutex_ guards fd_, generation_ and sync_in_progress_ (and orders
    // updates of the two counts). One SyncAppended fsyncs at a time; callers
    // that arrive meanwhile wait on sync_done_ and are all released together
    // when an fsync covers them. (A plain mutex around the fsync is not
    // enough: it is not FIFO, so a caller already covered could wait behind
    // a newcomer's whole fsync, and the fsyncs stopped being shared.)
    std::mutex file_mutex_;
    std::condition_variable sync_done_;
    bool sync_in_progress_ = false;
    int fd_ = -1;
    std::uint64_t generation_ = 0;  // bumped by Rewrite: a sync of an older file counts for nothing
    mutable std::atomic<std::uint64_t> written_{0};
    mutable std::atomic<std::uint64_t> durable_{0};
    mutable std::atomic<LogIndex> base_index_{0};  // M5
    mutable std::atomic<Term> base_term_{0};

    // Bug I (Phase 5). Replay records where the last complete, valid record
    // ends. If the file is longer (a torn or corrupt tail from a crash), the
    // first open for appending cuts it back to this size, so that new
    // records follow valid ones and stay readable. -1 = not replayed.
    mutable long long valid_bytes_ = -1;
};

}  // namespace raft