#include "raft/persistent_node.h"

#include <cstdlib>

namespace raft {

PersistentRaftNode::PersistentRaftNode(NodeId self_id, std::string state_path,
                                       std::string log_path, std::string kv_data_dir)
    : term_store_(std::move(state_path)),
      log_store_(std::move(log_path)),
      kv_engine_(kv_data_dir) {
    state_.self_id = self_id;
    term_store_.SetCounters(&counters_);
    log_store_.SetCounters(&counters_);

    log_store_.Replay([this](Term term, const std::string& command) {
        state_.log.append(term, command);
    });

    if (const auto persisted = term_store_.Load()) {
        state_.current_term = persisted->current_term;
        state_.voted_for = persisted->voted_for;
    }

    // last_applied_seq_ starts empty on purpose — see design notes §3.2.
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
    state_.self_durable_index = static_cast<LogIndex>(log_store_.durable_records());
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
    if (kv_engine_.Get(version_key_for(cmd.key), &stored)) {
        const std::uint64_t stored_version = std::strtoull(stored.c_str(), nullptr, 10);
        if (cmd.version <= stored_version) return;  // not newer: no effect
    }
    kv_engine_.Put(cmd.key, cmd.value);
    kv_engine_.Put(version_key_for(cmd.key), std::to_string(cmd.version));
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
            kv_engine_.Put(cmd->key, cmd->value);
        } else if (cmd->type == CommandType::kPutIfNewer) {
            ApplyPutIfNewer(*cmd);
        } else {
            kv_engine_.Delete(cmd->key);
        }
        last_seq = cmd->sequence_num;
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
    return kv_engine_.Get(key, out_value);
}

}  // namespace raft