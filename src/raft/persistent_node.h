#pragma once

#include <map>
#include <memory>
#include <optional>
#include <string>

#include "raft/command.h"
#include "raft/persistence.h"
#include "raft/snapshot.h"
#include "raft/state_machine.h"
#include "storage/kv_engine.h"

namespace raft {

class PersistentRaftNode {
public:
    PersistentRaftNode(NodeId self_id, std::string state_path, std::string log_path,
                       std::string kv_data_dir);

    const RaftState& state() const { return state_; }

    struct DurableResult {
        HandleResult result;
        bool persisted = true;
    };
    DurableResult Handle(NodeId from, const Event& event, std::size_t cluster_size);

    struct DurableProposeResult {
        ProposeResult result;
        bool persisted = true;
    };
    DurableProposeResult Propose(std::string command);

    // Step 9a: client_id/sequence_num identify the request for apply-
    // time deduplication (design notes §2.1/§3.2) — NOT checked here at
    // propose time (design notes §3.3); a retried request still appends
    // a new log entry, but will be a no-op when applied.
    DurableProposeResult ProposePut(ClientId client_id, SequenceNum sequence_num,
                                    const std::string& key, const std::string& value);
    DurableProposeResult ProposeDelete(ClientId client_id, SequenceNum sequence_num,
                                       const std::string& key);

    // Flag #2 fix: appends the new-term no-op entry (see command.h). Only
    // meaningful on a node that has just become leader.
    DurableProposeResult ProposeNoop();

    // Flag #3: a conditional put, decided at APPLY time on every replica:
    // stores `value` only if `version` is greater than the version stored
    // with `key`. Whether it took effect is not reported here (it is not
    // known until the entry applies); callers read the key back.
    DurableProposeResult ProposePutIfNewer(ClientId client_id, SequenceNum sequence_num,
                                           const std::string& key, std::uint64_t version,
                                           const std::string& value);

    bool Get(const std::string& key, std::string* out_value);

    // Phase 5 (M3b, group commit). While set, a proposal on the leader
    // writes its entry to the log file but does NOT fsync it: the caller
    // (RaftNode) sends the entry to followers first and then calls SyncLog
    // and OnLogDurable. Followers, votes, truncation and the no-op always
    // fsync before they act, as before.
    void SetDeferLeaderFsync(bool defer) { defer_leader_fsync_ = defer; }

    // M3b. fsyncs every log record written so far, sharing one fsync among
    // all callers that arrive while one is running. Thread-safe and meant to
    // be called WITHOUT the caller's node lock (it touches only the log
    // store, which has its own locks). False if fsync failed.
    bool SyncLog() { return log_store_.SyncAppended(); }

    // M3b. Call under the node lock after SyncLog: records how far the
    // log is now durable and, on a leader, commits and applies whatever that
    // completes. The returned to_apply has already been applied.
    HandleResult OnLogDurable(std::size_t cluster_size);

    // Phase 5 (M5). Snapshots the state machine at last_applied (unless a
    // snapshot is already there), then drops the log up to `keep_entries`
    // entries before that point and rewrites the log file. Snapshots live
    // in <kv_data_dir>/snapshots; the newest two are kept. Call under the
    // node lock. Returns false if the snapshot or the log rewrite failed (the
    // log on disk then still holds everything it held).
    //
    // On construction, if a snapshot exists, the KV engine is rebuilt from
    // the newest one (the engine directory's old contents are discarded) and
    // last_applied = commit_index = its index: the KV state is exactly the
    // snapshot plus the log entries applied after it.
    bool TakeSnapshot(std::uint64_t keep_entries);
    LogIndex snapshot_index() const { return snapshot_index_; }

    // M5, leader side: the newest complete snapshot, to send to a follower.
    std::optional<LoadedSnapshot> LatestSnapshot() const { return snapshots_.LoadLatest(); }

    // M5: take a snapshot (TakeSnapshot(keep_entries)) as soon as
    // `threshold_entries` entries have been applied since the last one,
    // right where they are applied. 0 (the default) = never.
    void SetSnapshotPolicy(std::uint64_t threshold_entries, std::uint64_t keep_entries) {
        snapshot_threshold_ = threshold_entries;
        snapshot_keep_ = keep_entries;
    }

    // Phase 5 (M3a): this node's counters (STATS). Safe to read from any
    // thread; RaftNode and ClientServer add their own counts to the same set.
    NodeCounters& counters() { return counters_; }

private:
    bool PersistTermVoteIfChanged(Term old_term, std::optional<NodeId> old_voted_for);
    bool PersistNewLogEntries(LogIndex old_log_size, bool sync = true);
    void RefreshDurableIndex();
    void ApplyCommitted(const std::vector<LogEntry>& to_apply);
    void ApplyPutIfNewer(const Command& cmd);

    void RestoreFromSnapshot();
    // M5: the KV engine becomes exactly `snap`'s SSTables (old engine files
    // in kv_data_dir are deleted first). Aborts if it cannot be done.
    void LoadEngineFrom(const LoadedSnapshot& snap);
    // M5, follower side: stores one InstallSnapshot chunk and fills in the
    // reply the core queued. On the last chunk, installs the snapshot.
    void TakeSnapshotChunk(const InstallSnapshotRequest& req, HandleResult& result);
    bool InstallStagedSnapshot(const InstallSnapshotRequest& req);
    // M5: rewrites the log file after the in-memory log's base moved; aborts
    // on failure (appends would otherwise land at the wrong indexes).
    void RewriteLogOrDie(const char* why);

    RaftState state_;
    TermVoteStore term_store_;
    PersistedLogStore log_store_;
    std::string kv_data_dir_;
    SnapshotStore snapshots_;
    std::unique_ptr<KVEngine> kv_engine_;
    LogIndex snapshot_index_ = 0;  // M5: newest snapshot (0 = none)
    std::uint64_t snapshot_threshold_ = 0;
    std::uint64_t snapshot_keep_ = 0;

    // M5: the snapshot being received from a leader, staged in
    // <kv_data_dir>/snapshots/incoming. Volatile: after a restart the leader
    // is told to start again from chunk 0.
    struct Incoming {
        bool active = false;
        LogIndex index = 0;
        Term term = 0;
        std::uint64_t next_seq = 0;
    };
    Incoming incoming_;

    // Step 9a: last applied sequence number per client. Rebuilt by
    // replaying the log; M5: also saved in each snapshot, since the log
    // before a snapshot is gone.
    std::map<ClientId, SequenceNum> last_applied_seq_;

    NodeCounters counters_;
    bool defer_leader_fsync_ = false;
};

}  // namespace raft