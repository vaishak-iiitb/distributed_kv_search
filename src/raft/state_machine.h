#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <type_traits>
#include <variant>
#include <vector>

#include "raft/log.h"
#include "raft/rpc.h"

namespace raft {

enum class Role {
    kFollower,
    kCandidate,
    kLeader,
};

const char* to_string(Role role);

inline constexpr NodeId kBroadcast = static_cast<NodeId>(-1);

struct RaftState {
    NodeId self_id = 0;
    Role role = Role::kFollower;
    Term current_term = 0;
    std::optional<NodeId> voted_for;

    Log log;

    std::set<NodeId> votes_received;

    std::map<NodeId, LogIndex> next_index;
    std::map<NodeId, LogIndex> match_index;

    // Step 7: volatile on every node (design doc §2.2 — never persisted).
    // commit_index: highest index known safe to apply (leader computes
    // it; followers adopt it from leaderCommit). last_applied: highest
    // index actually handed to the caller via HandleResult::to_apply.
    LogIndex commit_index = 0;
    LogIndex last_applied = 0;

    // Phase 5 (M1a, single-node groups). The cluster_size passed to the most
    // recent handle() call. propose() has no cluster_size parameter (its
    // signature is kept), so it reads this to apply the commit rule at once
    // when the leader alone is a majority. 0 = not known yet, in which case
    // propose() behaves as before and commits only on acks.
    std::size_t known_cluster_size = 0;

    // Phase 5 (M3b, group commit). The highest log index this node has made
    // durable (fsync'd). A leader counts its OWN copy toward a majority only
    // up to here: it may send entries to followers before its own fsync has
    // finished (Raft thesis §10.2.1), but until then its copy can still be
    // lost in a crash. Unset = the whole log is durable, which is what the
    // pure-core tests and FakeCluster assume (and what was true before M3b).
    std::optional<LogIndex> self_durable_index;

    // Phase 5 (M3c, batching). A leader keeps at most one AppendEntries
    // that carries entries outstanding per peer: a peer is in `in_flight`
    // from when such a request is sent until a reply that answers it (a
    // failure, or a success that advances match_index to at least
    // in_flight_end). Entries proposed
    // meanwhile wait and go out together in the next request, up to
    // max_batch_entries entries and max_batch_bytes of commands (always at
    // least one entry). A request or reply that is lost leaves the peer in
    // `in_flight`; once the peer's match_index has not moved for two
    // heartbeat intervals, a heartbeat carries the batch again
    // (RaftNode::BuildHeartbeatFor), and its reply resumes sending. Cleared
    // when the node becomes leader.
    std::set<NodeId> in_flight;
    // The last index the request in flight to each peer carries. An ack that
    // advances match_index but stays below it answers an earlier request
    // (a broadcast entry after an election, a heartbeat resend): it counts
    // toward commit but does not end the wait, or the next batch would
    // overlap the one still in flight. No entry = any advancing ack answers.
    std::map<NodeId, LogIndex> in_flight_end;
    std::size_t max_batch_entries = 64;
    std::size_t max_batch_bytes = 1u << 20;
};

struct TermUpdateResult {
    bool stepped_down = false;
};

TermUpdateResult maybe_update_term(RaftState& state, Term observed_term);

bool candidate_log_is_at_least_as_up_to_date(Term candidate_last_log_term,
                                             LogIndex candidate_last_log_index,
                                             Term our_last_log_term,
                                             LogIndex our_last_log_index);

struct ElectionTimeout {};

template <typename T>
struct Received {
    T message;
};

using Event = std::variant<ElectionTimeout, Received<RequestVoteRequest>,
                           Received<RequestVoteResponse>,
                           Received<AppendEntriesRequest>,
                           Received<AppendEntriesResponse>,
                           Received<InstallSnapshotRequest>,    // M5
                           Received<InstallSnapshotResponse>>;  // M5

struct Outgoing {
    NodeId to;
    Message message;
};

struct HandleResult {
    std::vector<Outgoing> messages;
    bool became_leader = false;
    std::optional<LogIndex> truncated_to;

    // Step 7: entries between the old and new last_applied, in order —
    // newly safe to apply to the state machine. Empty unless
    // commit_index advanced during this call. See design notes §3.1.
    std::vector<LogEntry> to_apply;

    // Phase 5 (M5). Leader: peers whose next entry is at or below the log's
    // base, so no AppendEntries can bring them up to date; the caller sends
    // them a snapshot. A peer may be listed again while one is under way.
    std::vector<NodeId> snapshot_needed;

    // M5. Follower: an InstallSnapshotRequest of the current term arrived.
    // The core has done the term check and queued an InstallSnapshotResponse
    // carrying only its term; the caller stores the chunk, fills in seq,
    // next_seq and installed, and on the last chunk calls install_snapshot().
    bool snapshot_chunk_accepted = false;
};

HandleResult handle(RaftState& state, NodeId from, const Event& event,
                    std::size_t cluster_size);

struct ProposeResult {
    bool accepted = false;
    LogIndex index = 0;
    HandleResult to_send;
};

ProposeResult propose(RaftState& state, std::string command);

// Phase 5 (M3b). Call after raising state.self_durable_index: on a leader,
// re-runs the commit rule (its own copy may now complete a majority, e.g.
// in a single-node group or when followers acked first). Returns any newly
// committed entries in to_apply. On a non-leader it does nothing.
HandleResult on_leader_log_durable(RaftState& state, std::size_t cluster_size);

// Phase 5 (M3c). The AppendEntries a leader sends to a peer whose next
// index is `next`: entries [next, next + n - 1], where n is as many as fit
// within state.max_batch_entries and state.max_batch_bytes, at least one if
// next <= last_index, and none if next > last_index (a heartbeat).
AppendEntriesRequest build_append_entries(const RaftState& state, LogIndex next);

// Phase 5 (M5). Follower: the snapshot through (index, term) is now this
// node's state machine. If its log holds an entry at `index` with `term`,
// the entries after it stay (Raft §7); otherwise the whole log goes.
// commit_index and last_applied become `index`. Returns false, changing
// nothing, if commit_index is already at or past `index` (an old snapshot).
bool install_snapshot(RaftState& state, LogIndex index, Term term);

}  // namespace raft