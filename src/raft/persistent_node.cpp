#include "raft/persistent_node.h"

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <sstream>

#include "storage/file_sync.h"

namespace raft {

PersistentRaftNode::PersistentRaftNode(NodeId self_id, std::string state_path,
                                       std::string log_path, std::string kv_data_dir)
    : term_store_(std::move(state_path)),
      log_store_(std::move(log_path)),
      kv_data_dir_(std::move(kv_data_dir)),
      snapshots_(kv_data_dir_ + "/snapshots", RaftFsyncEnabled()) {
    state_.self_id = self_id;
    term_store_.SetCounters(&counters_);
    log_store_.SetCounters(&counters_);

    std::vector<LogEntry> replayed;
    log_store_.Replay([&replayed](Term term, const std::string& command) {
        replayed.push_back(LogEntry{term, command});
    });
    state_.log.reset(log_store_.base_index(), log_store_.base_term());  // M5: 0, 0 if never compacted
    for (LogEntry& e : replayed) state_.log.append(e.term, std::move(e.command));

    if (const auto persisted = term_store_.Load()) {
        state_.current_term = persisted->current_term;
        state_.voted_for = persisted->voted_for;
    }

    RestoreFromSnapshot();
    if (!kv_engine_) kv_engine_ = std::make_unique<KVEngine>(kv_data_dir_);
}

void PersistentRaftNode::RestoreFromSnapshot() {
    namespace fs = std::filesystem;
    const auto snap = snapshots_.LoadLatest();
    if (!snap) return;  // no snapshot: the engine directory and a full replay, as before M5
    const SnapshotMeta& meta = snap->meta;
    if (meta.last_included_index < state_.log.base_index()) {
        // Entries between the snapshot and the log's start are in no file:
        // a newer snapshot existed and is unreadable. Never guess.
        std::fprintf(stderr, "snapshot %s ends at %llu but the log starts after %llu; entries are missing\n",
                     snap->dir.c_str(), static_cast<unsigned long long>(meta.last_included_index),
                     static_cast<unsigned long long>(state_.log.base_index()));
        std::abort();
    }

    LoadEngineFrom(*snap);

    snapshot_index_ = meta.last_included_index;
    state_.commit_index = meta.last_included_index;
    state_.last_applied = meta.last_included_index;
    last_applied_seq_ = meta.dedup;

    // The log may end before the snapshot: a leader applies entries a
    // majority of followers stored even if its own copy was not yet durable
    // (M3b), so a crash can lose its log tail but not the snapshot. Entries up
    // to the snapshot are then known only through it.
    if (state_.log.last_index() < meta.last_included_index) {
        state_.log.reset(meta.last_included_index, meta.last_included_term);
        RewriteLogOrDie("restoring a snapshot past the log's end");
    } else if (meta.last_included_index > state_.log.base_index() &&
               state_.log.term_at(meta.last_included_index) != meta.last_included_term) {
        // A snapshot installed from a leader, then a crash before the log was
        // rewritten: the old log disagrees with it, so all of it goes (Raft §7).
        state_.log.reset(meta.last_included_index, meta.last_included_term);
        RewriteLogOrDie("restoring a snapshot the log conflicts with");
    }
}

void PersistentRaftNode::LoadEngineFrom(const LoadedSnapshot& snap) {
    namespace fs = std::filesystem;
    // The engine directory may be ahead of the snapshot (it applied entries
    // after it) or behind it (a snapshot installed from a leader). Neither is
    // trusted: it becomes exactly the snapshot's SSTables.
    kv_engine_.reset();
    std::error_code ec;
    fs::create_directories(kv_data_dir_, ec);
    for (const auto& e : fs::directory_iterator(kv_data_dir_, ec)) {
        const std::string name = e.path().filename().string();
        const bool engine_file = (name.rfind("wal_", 0) == 0 && name.size() > 4 &&
                                  name.compare(name.size() - 4, 4, ".log") == 0) ||
                                 (name.rfind("sst_", 0) == 0 && name.size() > 4 &&
                                  name.compare(name.size() - 4, 4, ".sst") == 0);
        if (engine_file) fs::remove(e.path(), ec);
    }
    for (const SnapshotFile& f : snap.meta.files) {
        fs::create_hard_link(snap.dir + "/" + f.name, kv_data_dir_ + "/" + f.name, ec);
        if (ec) {
            std::fprintf(stderr, "snapshot %s: cannot link %s into %s: %s\n", snap.dir.c_str(),
                         f.name.c_str(), kv_data_dir_.c_str(), ec.message().c_str());
            std::abort();  // the engine directory is now incomplete; never serve from it
        }
    }
    kv_engine_ = std::make_unique<KVEngine>(kv_data_dir_);
}

void PersistentRaftNode::RewriteLogOrDie(const char* why) {
    if (log_store_.Rewrite(state_.log)) {
        RefreshDurableIndex();
        return;
    }
    std::fprintf(stderr, "raft log: rewrite failed (%s); stopping: later appends would land at the wrong indexes\n",
                 why);
    std::abort();
}

void PersistentRaftNode::TakeSnapshotChunk(const InstallSnapshotRequest& req, HandleResult& result) {
    namespace fs = std::filesystem;
    InstallSnapshotResponse* resp = nullptr;
    for (auto& out : result.messages) {
        if (auto* r = std::get_if<InstallSnapshotResponse>(&out.message)) resp = r;
    }
    if (resp == nullptr) return;
    const std::string dir = snapshots_.root() + "/incoming";
    std::error_code ec;

    // Already committed through it (an install whose reply was lost, or a
    // leader that does not know how far we are): nothing to store.
    if (state_.commit_index >= req.last_included_index) {
        resp->next_seq = req.seq + 1;
        resp->installed = true;
        return;
    }
    if (req.seq == 0) {  // a transfer starts (or starts over)
        fs::remove_all(dir, ec);
        fs::create_directories(dir, ec);
        incoming_ = Incoming{!ec, req.last_included_index, req.last_included_term, 0};
    }
    const bool same = incoming_.active && incoming_.index == req.last_included_index &&
                      incoming_.term == req.last_included_term;
    if (!same || req.seq != incoming_.next_seq) {
        resp->next_seq = same ? incoming_.next_seq : 0;  // "send that one" / "start over"
        return;
    }
    const std::string& name = req.file_name;
    const bool bad_name = name.empty() || name == "." || name == ".." || name.find('/') != std::string::npos ||
                          (req.done_all && name != "MANIFEST");
    bool ok = !bad_name;
    if (ok) {
        std::ofstream out(dir + "/" + name, std::ios::binary | std::ios::app);
        out.write(req.data.data(), static_cast<std::streamsize>(req.data.size()));
        out.flush();
        ok = static_cast<bool>(out);
    }
    if (ok && req.file_done && RaftFsyncEnabled()) ok = filesync::SyncFile(dir + "/" + name);
    if (!ok) {
        std::fprintf(stderr, "snapshot chunk %llu of %s rejected (%s)\n", static_cast<unsigned long long>(req.seq),
                     name.c_str(), bad_name ? "bad file name" : "write failed");
        incoming_ = Incoming{};
        resp->next_seq = 0;
        return;
    }
    NodeCounters::Add(counters_.snapshot_chunks_received);
    resp->next_seq = ++incoming_.next_seq;
    if (req.done_all) {
        resp->installed = InstallStagedSnapshot(req);
        if (!resp->installed) resp->next_seq = 0;
        incoming_ = Incoming{};
    }
}

bool PersistentRaftNode::InstallStagedSnapshot(const InstallSnapshotRequest& req) {
    namespace fs = std::filesystem;
    const std::string dir = snapshots_.root() + "/incoming";
    const bool sync = RaftFsyncEnabled();
    std::error_code ec;

    // The same checks LoadLatest makes, before anything changes.
    std::ifstream in(dir + "/MANIFEST", std::ios::binary);
    std::ostringstream text;
    text << in.rdbuf();
    const auto meta = DecodeManifest(text.str());
    if (!meta || meta->last_included_index != req.last_included_index ||
        meta->last_included_term != req.last_included_term) {
        std::fprintf(stderr, "snapshot %llu from leader: bad MANIFEST\n",
                     static_cast<unsigned long long>(req.last_included_index));
        return false;
    }
    for (const SnapshotFile& f : meta->files) {
        const auto size = fs::file_size(dir + "/" + f.name, ec);
        if (ec || size != f.size) {
            std::fprintf(stderr, "snapshot %llu from leader: %s missing or the wrong size\n",
                         static_cast<unsigned long long>(req.last_included_index), f.name.c_str());
            return false;
        }
    }

    // 1. The snapshot becomes durable and visible: a restart from here on
    //    rebuilds the state machine from it (RestoreFromSnapshot), whatever
    //    happens below.
    const std::string final_dir = snapshots_.root() + "/" + SnapshotStore::DirName(meta->last_included_index);
    fs::remove_all(final_dir, ec);
    if ((sync && !filesync::SyncDir(dir)) || std::rename(dir.c_str(), final_dir.c_str()) != 0 ||
        (sync && !filesync::SyncDir(snapshots_.root()))) {
        std::fprintf(stderr, "snapshot %llu from leader: cannot move it into place\n",
                     static_cast<unsigned long long>(req.last_included_index));
        return false;
    }
    // 2. The log, then the state machine.
    if (!install_snapshot(state_, meta->last_included_index, meta->last_included_term)) return true;
    RewriteLogOrDie("installing a snapshot");
    LoadEngineFrom(LoadedSnapshot{final_dir, *meta});
    last_applied_seq_ = meta->dedup;
    snapshot_index_ = meta->last_included_index;
    NodeCounters::Add(counters_.snapshots_installed);
    snapshots_.Prune(2);
    std::fprintf(stderr, "raft node %u: installed snapshot %llu from the leader\n",
                 static_cast<unsigned>(state_.self_id), static_cast<unsigned long long>(meta->last_included_index));
    return true;
}

bool PersistentRaftNode::TakeSnapshot(std::uint64_t keep_entries) {
    const LogIndex index = state_.last_applied;
    if (index <= snapshot_index_) return true;
    SnapshotMeta meta;
    meta.last_included_index = index;
    meta.last_included_term = state_.log.term_at(index);
    meta.dedup = last_applied_seq_;
    const bool sync = RaftFsyncEnabled();
    const bool made = snapshots_.Create(meta, [&](const std::string& dir, std::vector<std::string>* names) {
        return kv_engine_->Checkpoint(dir, sync, names);
    });
    if (!made) return false;
    snapshot_index_ = index;
    NodeCounters::Add(counters_.snapshots_taken);

    // Only now, with the snapshot durable, may the log before it go.
    const LogIndex through = index > keep_entries ? index - keep_entries : 0;
    if (through > state_.log.base_index()) {
        state_.log.compact_through(through);
        RewriteLogOrDie("compacting the log after a snapshot");
    }
    snapshots_.Prune(2);
    return true;
}

bool PersistentRaftNode::PersistTermVoteIfChanged(
    Term old_term, std::optional<NodeId> old_voted_for) {
    if (state_.current_term == old_term && state_.voted_for == old_voted_for) {
        return true;
    }
    PersistedTermVote to_save;
    to_save.current_term = state_.current_term;
    to_save.voted_for = state_.voted_for;
    return term_store_.Save(to_save);
}

bool PersistentRaftNode::PersistNewLogEntries(LogIndex old_log_size, bool sync) {
    // M3b: all new entries in ONE write and (if sync) ONE fsync, instead of
    // one fsync per entry. No new entries: nothing to write, nothing to sync.
    if (state_.log.last_index() <= old_log_size) return true;
    std::vector<LogEntry> entries;
    entries.reserve(state_.log.last_index() - old_log_size);
    for (LogIndex i = old_log_size + 1; i <= state_.log.last_index(); ++i) {
        const auto entry = state_.log.at(i);
        if (!entry) return false;
        entries.push_back(*entry);
    }
    return log_store_.AppendBatch(entries, sync);
}

void PersistentRaftNode::RefreshDurableIndex() {
    state_.self_durable_index = log_store_.durable_index();
}

HandleResult PersistentRaftNode::OnLogDurable(std::size_t cluster_size) {
    RefreshDurableIndex();
    HandleResult result = on_leader_log_durable(state_, cluster_size);
    ApplyCommitted(result.to_apply);
    return result;
}

// Flag #3. A version max-register: the key ends up holding the value with
// the highest version ever proposed for it, whatever order the entries
// apply in. That matters here because `last_applied` is not persisted: on
// restart the WHOLE log is applied again on top of the KV state already on
// disk. A max-register gives the same result either way; a value-based
// compare-and-swap would not (docs/phase3/atomic-publish.md has the
// counterexample).
//
// The value is written before the version. A crash between the two leaves
// the new value with the old version, and the replay on restart applies the
// entry again and writes both. The other order could leave the new version
// next to the old value, and the replay would then skip the entry.
void PersistentRaftNode::ApplyPutIfNewer(const Command& cmd) {
    std::string stored;
    if (kv_engine_->Get(version_key_for(cmd.key), &stored)) {
        const std::uint64_t stored_version = std::strtoull(stored.c_str(), nullptr, 10);
        if (cmd.version <= stored_version) return;  // not newer: no effect
    }
    kv_engine_->Put(cmd.key, cmd.value);
    kv_engine_->Put(version_key_for(cmd.key), std::to_string(cmd.version));
}

void PersistentRaftNode::ApplyCommitted(const std::vector<LogEntry>& to_apply) {
    NodeCounters::Add(counters_.entries_applied, to_apply.size());
    for (const LogEntry& entry : to_apply) {
        if (is_noop_command(entry.command)) continue;  // leader's new-term no-op: nothing to apply
        const auto cmd = decode_command(entry.command);
        if (!cmd) continue;  // malformed — see Step 7b design notes §3.3

        // Step 9a: apply-time dedup (design notes §2.1/§2.2). A request
        // whose sequence_num is <= the last one we've already applied
        // for this client is a retry of something already in effect —
        // skip it, do not call Put/Delete again.
        auto& last_seq = last_applied_seq_[cmd->client_id];  // 0 if first-ever
        if (cmd->sequence_num <= last_seq && last_applied_seq_.count(cmd->client_id) > 0 &&
            last_seq != 0) {
            continue;
        }
        // Note: a fresh client's very first request legitimately has
        // last_seq == 0 after map default-construction, which could
        // collide with a (disallowed) sequence_num of 0 — client
        // sequence numbers are expected to start at 1, matching
        // "monotonically increasing" starting from a real first value
        // (design notes §2.3); sequence_num 0 is never a valid request.

        if (cmd->type == CommandType::kPut) {
            kv_engine_->Put(cmd->key, cmd->value);
        } else if (cmd->type == CommandType::kPutIfNewer) {
            ApplyPutIfNewer(*cmd);
        } else {
            kv_engine_->Delete(cmd->key);
        }
        last_seq = cmd->sequence_num;
    }

    // M5: snapshot right here, where last_applied moves, so the log never
    // runs more than one batch of entries past the threshold.
    if (snapshot_threshold_ > 0 && state_.last_applied >= snapshot_index_ + snapshot_threshold_ &&
        !TakeSnapshot(snapshot_keep_)) {
        std::fprintf(stderr, "raft node %u: snapshot at %llu failed\n", static_cast<unsigned>(state_.self_id),
                     static_cast<unsigned long long>(state_.last_applied));
    }
}

PersistentRaftNode::DurableResult PersistentRaftNode::Handle(
    NodeId from, const Event& event, std::size_t cluster_size) {
    const Term old_term = state_.current_term;
    const std::optional<NodeId> old_voted_for = state_.voted_for;
    const LogIndex old_log_size = state_.log.last_index();

    RefreshDurableIndex();  // M3b: the commit rule counts our copy only this far
    HandleResult result = handle(state_, from, event, cluster_size);

    if (!PersistTermVoteIfChanged(old_term, old_voted_for)) {
        return DurableResult{HandleResult{}, /*persisted=*/false};
    }

    if (result.truncated_to.has_value()) {
        if (!log_store_.Rewrite(state_.log)) {
            return DurableResult{HandleResult{}, /*persisted=*/false};
        }
    } else if (!PersistNewLogEntries(old_log_size)) {
        return DurableResult{HandleResult{}, /*persisted=*/false};
    }
    // M3b: a node that is not leader must never acknowledge an entry that
    // is not durable. If it wrote entries as leader without fsync (group
    // commit) and has just stepped down, they may still be unsynced, and a
    // success reply can cover them even when this request carried none.
    if (state_.role != Role::kLeader &&
        log_store_.durable_records() < log_store_.written_records() && !log_store_.SyncAppended()) {
        return DurableResult{HandleResult{}, /*persisted=*/false};
    }
    RefreshDurableIndex();

    ApplyCommitted(result.to_apply);

    if (result.snapshot_chunk_accepted) {  // M5
        TakeSnapshotChunk(std::get<Received<InstallSnapshotRequest>>(event).message, result);
    }

    return DurableResult{std::move(result), /*persisted=*/true};
}

PersistentRaftNode::DurableProposeResult PersistentRaftNode::Propose(std::string command) {
    const LogIndex old_log_size = state_.log.last_index();

    ProposeResult result = propose(state_, std::move(command));
    if (!result.accepted) {
        return DurableProposeResult{std::move(result), /*persisted=*/true};
    }

    if (!PersistNewLogEntries(old_log_size, /*sync=*/!defer_leader_fsync_)) {
        return DurableProposeResult{ProposeResult{}, /*persisted=*/false};
    }
    NodeCounters::Add(counters_.proposals);

    ApplyCommitted(result.to_send.to_apply);
    if (!defer_leader_fsync_ && state_.known_cluster_size > 0) {
        // Synced now: our own copy may complete a majority (a 1-node group).
        // known_cluster_size == 0 means handle() never ran, so the group size
        // is unknown; the commit rule must not guess it.
        HandleResult now_durable = OnLogDurable(state_.known_cluster_size);
        for (auto& e : now_durable.to_apply) result.to_send.to_apply.push_back(std::move(e));
    }

    return DurableProposeResult{std::move(result), /*persisted=*/true};
}

PersistentRaftNode::DurableProposeResult PersistentRaftNode::ProposePut(
    ClientId client_id, SequenceNum sequence_num, const std::string& key,
    const std::string& value) {
    Command cmd;
    cmd.type = CommandType::kPut;
    cmd.client_id = client_id;
    cmd.sequence_num = sequence_num;
    cmd.key = key;
    cmd.value = value;
    return Propose(encode_command(cmd));
}

PersistentRaftNode::DurableProposeResult PersistentRaftNode::ProposeDelete(
    ClientId client_id, SequenceNum sequence_num, const std::string& key) {
    Command cmd;
    cmd.type = CommandType::kDelete;
    cmd.client_id = client_id;
    cmd.sequence_num = sequence_num;
    cmd.key = key;
    return Propose(encode_command(cmd));
}

PersistentRaftNode::DurableProposeResult PersistentRaftNode::ProposePutIfNewer(
    ClientId client_id, SequenceNum sequence_num, const std::string& key, std::uint64_t version,
    const std::string& value) {
    Command cmd;
    cmd.type = CommandType::kPutIfNewer;
    cmd.client_id = client_id;
    cmd.sequence_num = sequence_num;
    cmd.key = key;
    cmd.value = value;
    cmd.version = version;
    return Propose(encode_command(cmd));
}

PersistentRaftNode::DurableProposeResult PersistentRaftNode::ProposeNoop() {
    return Propose(std::string(kNoopCommand));
}

bool PersistentRaftNode::Get(const std::string& key, std::string* out_value) {
    return kv_engine_->Get(key, out_value);
}

}  // namespace raft