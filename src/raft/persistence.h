#pragma once

#include <atomic>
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

    // Records appended to the file / known durable (fsync'd). Without
    // compaction a record count is also the index of the last such entry.
    std::uint64_t written_records() const { return written_.load(); }
    std::uint64_t durable_records() const { return durable_.load(); }

    std::size_t Replay(
        const std::function<void(Term, const std::string&)>& callback) const;

    // Step 6: fully rewrites the on-disk log to match `log`, using the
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
    // file_mutex_ guards fd_ and generation_ (and orders updates of the two
    // counts). sync_mutex_ lets one SyncAppended run at a time; the others
    // queue behind it and usually find their records already durable.
    std::mutex file_mutex_;
    std::mutex sync_mutex_;
    int fd_ = -1;
    std::uint64_t generation_ = 0;  // bumped by Rewrite: a sync of an older file counts for nothing
    mutable std::atomic<std::uint64_t> written_{0};
    mutable std::atomic<std::uint64_t> durable_{0};

    // Bug I (Phase 5). Replay records where the last complete, valid record
    // ends. If the file is longer (a torn or corrupt tail from a crash), the
    // first open for appending cuts it back to this size, so that new
    // records follow valid ones and stay readable. -1 = not replayed.
    mutable long long valid_bytes_ = -1;
};

}  // namespace raft