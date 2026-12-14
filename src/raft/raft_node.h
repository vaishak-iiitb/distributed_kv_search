#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "raft/election_timer.h"
#include "raft/persistent_node.h"
#include "raft/raft_transport.h"
#include "raft/read_index.h"

namespace raft {

struct RaftNodeConfig {
    NodeId self_id = 0;
    int listen_port = 0;
    std::map<NodeId, PeerAddress> peers;
    std::string state_path;
    std::string log_path;
    std::string kv_data_dir;

    Duration election_timeout_min = Duration(150);
    Duration election_timeout_max = Duration(300);
    Duration heartbeat_interval = Duration(50);
    std::uint64_t election_timer_seed = 0;

    // TEST ONLY (Step 7, clock skew). The rate at which this node's timers
    // (election timeout, heartbeat interval) see time pass: 2.0 = this
    // node's clock runs twice as fast as real time, 0.5 = half as fast.
    // Raft's safety never depends on clocks, only its liveness does; the
    // chaos tests use this to check that. Must be > 0. Client-facing
    // timeouts (commit and read waits) always use real time.
    double clock_rate = 1.0;

    // Phase 5 (M5, snapshots). Once `snapshot_threshold_entries` entries
    // have been applied since the last snapshot, the node (right where it
    // applies them, under its lock) checkpoints its KV
    // engine at last_applied and drops its log up to `snapshot_keep_entries`
    // entries before that point (the tail lets a follower that is a little
    // behind catch up from the log). A follower that needs entries the
    // leader has compacted away gets a snapshot (InstallSnapshot). 0 = never
    // snapshot: the log grows forever, as before M5.
    std::uint64_t snapshot_threshold_entries = 10000;
    std::uint64_t snapshot_keep_entries = 1000;
    // M5: InstallSnapshot sends a snapshot's files in chunks of at most this
    // many bytes, one chunk in flight per follower; a chunk unanswered for
    // ten heartbeat intervals is sent again.
    std::size_t snapshot_chunk_bytes = 1u << 20;
};

class RaftNode {
public:
    explicit RaftNode(RaftNodeConfig config);
    ~RaftNode();

    RaftNode(const RaftNode&) = delete;
    RaftNode& operator=(const RaftNode&) = delete;

    bool Start();
    void Stop();

    // Non-blocking: returns once the entry is proposed and persisted
    // locally, NOT once committed. Kept for callers that manage their
    // own waiting (e.g. tests) — see *_AndWait below for the
    // commit-aware versions a real client should use.
    PersistentRaftNode::DurableProposeResult ProposePut(ClientId client_id,
                                                        SequenceNum sequence_num,
                                                        const std::string& key,
                                                        const std::string& value);
    PersistentRaftNode::DurableProposeResult ProposeDelete(ClientId client_id,
                                                           SequenceNum sequence_num,
                                                           const std::string& key);

    // Step 9c: blocks until the proposed entry commits, the outcome
    // becomes ambiguous (leadership/term changed), or `timeout` elapses
    // — see design notes §2.2 for what each outcome means and why only
    // `committed` is a confident success.
    struct ProposeWaitResult {
        PersistentRaftNode::DurableProposeResult durable;
        bool committed = false;
        bool lost_leadership = false;
        bool timed_out = false;
    };
    ProposeWaitResult ProposePutAndWait(ClientId client_id, SequenceNum sequence_num,
                                        const std::string& key, const std::string& value,
                                        Duration timeout);
    ProposeWaitResult ProposeDeleteAndWait(ClientId client_id, SequenceNum sequence_num,
                                           const std::string& key, Duration timeout);
    // Flag #3: `committed` means the entry is in the log for good, NOT that
    // the value was stored. That is decided when the entry applies (only a
    // greater version is stored); read the key back to find out.
    ProposeWaitResult ProposePutIfNewerAndWait(ClientId client_id, SequenceNum sequence_num,
                                               const std::string& key, std::uint64_t version,
                                               const std::string& value, Duration timeout);

    bool Get(const std::string& key, std::string* out_value);

    // A linearizable read, served only by the leader. Waits (up to `timeout`
    // in total) for two things:
    //  1. Flag #2 fix: this leader's election no-op is committed and applied,
    //     so every entry committed in earlier terms is in the state machine.
    //  2. Flag B fix (ReadIndex): read_index = commit_index when the read
    //     arrived; a majority has answered an AppendEntries sent after the
    //     read arrived, in this leader's term (so no newer leader existed at
    //     that point; see raft/read_index.h); and last_applied >= read_index.
    // kNotLeader: this node is not, or stopped being, the leader of the term
    // the read started in. kNotReady: still leader, but the read could not be
    // made safe in time (e.g. no majority reachable, as for a leader that has
    // been partitioned away). In both cases nothing was read.
    enum class ReadStatus { kFound, kNotFound, kNotLeader, kNotReady };
    struct ReadResult {
        ReadStatus status = ReadStatus::kNotLeader;
        std::string value;
    };
    ReadResult GetFromLeader(const std::string& key, Duration timeout);

    Role CurrentRole();

    // Phase 5 (M3a): this node's counters (fsyncs, AppendEntries sent, ...).
    // The counters are atomics, so this needs no lock and may be read while
    // the node runs. Formatted by NodeCounters::Format for the STATS command.
    NodeCounters& Counters() { return node_.counters(); }

    // Fault injection for tests. Production code never installs a filter.
    // The filter is consulted for every Raft message this node sends
    // (outgoing = true, peer = destination) or receives (outgoing = false,
    // peer = sender) and the message is silently dropped if it returns true,
    // exactly as if the network had lost it. Client traffic (ClientServer)
    // is not affected. An empty std::function (the default) drops nothing.
    using DropFilter = std::function<bool(NodeId peer, const Message& message, bool outgoing)>;
    void SetDropFilter(DropFilter filter);

    // Convenience on top of SetDropFilter: a network partition. Every
    // message to or from a peer in `blocked` is dropped, both directions.
    // An empty set restores normal operation.
    void SetBlockedPeers(std::set<NodeId> blocked);

    struct LeaderHint {
        std::optional<NodeId> leader_id;
        std::optional<PeerAddress> address;
    };
    LeaderHint KnownLeaderHint();

private:
    void OnMessage(NodeId from, const Message& message);
    // The only path to transport_.Send: applies the drop filter.
    void SendTo(NodeId to, const Message& message);
    bool ShouldDrop(NodeId peer, const Message& message, bool outgoing);
    void DrivingLoop();
    void DispatchAndSend(const HandleResult& result);
    void ResetElectionTimerIfWarranted(const Event& event, const HandleResult& result);
    void UpdateKnownLeader(const Event& event, const HandleResult& result);
    AppendEntriesRequest BuildHeartbeatFor(NodeId peer);

    // M5, leader side of InstallSnapshot. All under node_mutex_.
    void StartSnapshotTransferLocked(NodeId peer);
    void SendSnapshotChunkLocked(NodeId peer, std::uint64_t seq);
    void OnSnapshotResponseLocked(NodeId from, const InstallSnapshotResponse& resp);
    void MaintainSnapshotTransfersLocked(TimePoint now);

    // Flag #2 fix. Caller must hold node_mutex_.
    // Appends the new-term no-op and records it as the read barrier; returns
    // the messages to broadcast (empty if the append failed).
    HandleResult AppendLeaderNoopLocked();
    bool ReadBarrierPassedLocked() const;

    // ReadIndex. Caller must hold node_mutex_. Starts the next read round and
    // returns one heartbeat per peer to send (after releasing the mutex).
    std::vector<std::pair<NodeId, AppendEntriesRequest>> StartReadRoundLocked();

    // Step 9c: shared by both *_AndWait methods — see design notes §3.1.
    // Caller must NOT hold node_mutex_ when calling this.
    // Phase 5 (M3b): the shared body of the *_AndWait proposals. Runs
    // `propose_locked` under node_mutex_ with the leader's fsync deferred,
    // sends, group-fsyncs outside the mutex, then waits for the commit.
    ProposeWaitResult ProposeDeferredAndWait(
        const std::function<PersistentRaftNode::DurableProposeResult()>& propose_locked,
        Duration timeout);

    ProposeWaitResult WaitForCommit(Term proposed_term, LogIndex proposed_index,
                                    Duration timeout,
                                    PersistentRaftNode::DurableProposeResult durable);

    RaftNodeConfig config_;
    std::size_t cluster_size_;

    std::mutex node_mutex_;
    PersistentRaftNode node_;
    ElectionTimer election_timer_;
    std::optional<NodeId> known_leader_;

    // Flag #2 fix (guarded by node_mutex_): the no-op this node appended when
    // it last became leader. Reads are allowed once it is committed+applied.
    bool have_barrier_ = false;
    Term barrier_term_ = 0;
    LogIndex barrier_index_ = 0;

    // ReadIndex (guarded by node_mutex_). read_round_stamp_ mirrors
    // read_rounds_.current_round() so SendTo can stamp outgoing
    // AppendEntries without taking node_mutex_.
    ReadRounds read_rounds_;
    std::atomic<std::uint64_t> read_round_stamp_{0};

    // Step 9c: notified after every Handle() call that actually ran
    // (persisted == true) — see design notes §3.2 for why unconditional
    // notification is the right call here.
    std::condition_variable state_changed_cv_;

    // Own mutex, not node_mutex_: SendTo runs outside node_mutex_.
    std::mutex drop_filter_mutex_;
    DropFilter drop_filter_;

    RaftTransport transport_;

    std::atomic<bool> running_{false};
    std::thread driving_thread_;
    TimePoint last_heartbeat_sent_;
    // Phase 5 (M3c follow-up). Per peer: its match_index the last time a
    // heartbeat looked, and since when it has stayed there. A peer with a
    // request in flight whose match_index has not moved for
    // 2 * heartbeat_interval gets the batch again in its heartbeat (the
    // request or its reply was presumably lost); otherwise the heartbeat
    // carries no entries. Guarded by node_mutex_.
    struct PeerProgress {
        LogIndex match = 0;
        TimePoint since;
    };
    std::map<NodeId, PeerProgress> peer_progress_;

    // M5: a snapshot being sent to each follower that needs one.
    struct SnapshotTransfer {
        LoadedSnapshot snap;
        struct Chunk {
            std::size_t file = 0;  // index into files
            std::uint64_t offset = 0;
            std::uint64_t length = 0;
            bool file_done = false;
        };
        std::vector<std::string> files;  // the SSTables, then MANIFEST
        std::vector<Chunk> chunks;
        std::uint64_t in_flight_seq = 0;
        TimePoint sent_at;
    };
    std::map<NodeId, SnapshotTransfer> transfers_;

    // Clock skew (test only): this node's view of "now" for its timers.
    TimePoint LocalNow() const;
    const TimePoint clock_origin_ = Clock::now();
};

}  // namespace raft