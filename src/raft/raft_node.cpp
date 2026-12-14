#include "raft/raft_node.h"

#include <cstdio>
#include <cstdlib>
#include <algorithm>
#include <fstream>
#include <filesystem>

#include <chrono>
#include <thread>
#include <type_traits>
#include <variant>

namespace raft {

RaftNode::RaftNode(RaftNodeConfig config)
    : config_(config),
      cluster_size_(config.peers.size() + 1),
      node_(config.self_id, config.state_path, config.log_path, config.kv_data_dir),
      election_timer_(config.election_timeout_min, config.election_timeout_max,
                      config.election_timer_seed),
      transport_(config.self_id, config.listen_port, config.peers,
                [this](NodeId from, const Message& msg) { OnMessage(from, msg); }) {
    // M5, test knob: KV_SNAPSHOT_THRESHOLD / KV_SNAPSHOT_KEEP override the
    // config, so the chaos tests can make server processes snapshot (and
    // install snapshots) far more often than the defaults would.
    if (const char* v = std::getenv("KV_SNAPSHOT_THRESHOLD")) config_.snapshot_threshold_entries = std::strtoull(v, nullptr, 10);
    if (const char* v = std::getenv("KV_SNAPSHOT_KEEP")) config_.snapshot_keep_entries = std::strtoull(v, nullptr, 10);
    node_.SetSnapshotPolicy(config_.snapshot_threshold_entries, config_.snapshot_keep_entries);  // M5
}

RaftNode::~RaftNode() { Stop(); }

TimePoint RaftNode::LocalNow() const {
    const TimePoint real = Clock::now();
    if (config_.clock_rate == 1.0) return real;
    const auto elapsed = std::chrono::duration<double, Clock::period>(real - clock_origin_);
    return clock_origin_ + std::chrono::duration_cast<Clock::duration>(elapsed * config_.clock_rate);
}

bool RaftNode::Start() {
    if (!validate_timing_config(config_.heartbeat_interval, config_.election_timeout_min,
                                config_.election_timeout_max)) {
        return false;
    }
    if (!(config_.clock_rate > 0)) return false;
    if (!transport_.Start()) return false;

    {
        std::lock_guard<std::mutex> lock(node_mutex_);
        election_timer_.reset(LocalNow());
    }
    last_heartbeat_sent_ = LocalNow();

    running_ = true;
    driving_thread_ = std::thread(&RaftNode::DrivingLoop, this);
    return true;
}

void RaftNode::Stop() {
    if (!running_.exchange(false)) return;
    if (driving_thread_.joinable()) driving_thread_.join();
    transport_.Stop();
    // Wake any still-waiting ProposePutAndWait/ProposeDeleteAndWait
    // callers so they don't block past Stop() returning — their
    // predicate will see role/term in whatever final state they're in
    // and resolve to lost_leadership rather than hanging.
    state_changed_cv_.notify_all();
}

void RaftNode::SetDropFilter(DropFilter filter) {
    std::lock_guard<std::mutex> lock(drop_filter_mutex_);
    drop_filter_ = std::move(filter);
}

void RaftNode::SetBlockedPeers(std::set<NodeId> blocked) {
    if (blocked.empty()) {
        SetDropFilter(nullptr);
        return;
    }
    SetDropFilter([blocked = std::move(blocked)](NodeId peer, const Message&, bool) {
        return blocked.count(peer) > 0;
    });
}

bool RaftNode::ShouldDrop(NodeId peer, const Message& message, bool outgoing) {
    std::lock_guard<std::mutex> lock(drop_filter_mutex_);
    return drop_filter_ && drop_filter_(peer, message, outgoing);
}

void RaftNode::SendTo(NodeId to, const Message& message) {
    if (ShouldDrop(to, message, /*outgoing=*/true)) return;  // fault injection
    // ReadIndex: every AppendEntries carries the round current at SEND time.
    // A reply to it was therefore produced after the round started, which is
    // after every read waiting for that round arrived (raft/read_index.h).
    if (const auto* req = std::get_if<AppendEntriesRequest>(&message)) {
        NodeCounters& c = node_.counters();  // lock-free: atomics only
        NodeCounters::Add(c.append_entries_sent);
        if (req->entries.empty()) NodeCounters::Add(c.append_entries_empty);
        NodeCounters::Add(c.entries_sent, req->entries.size());
        AppendEntriesRequest stamped = *req;
        stamped.read_round = read_round_stamp_.load();
        transport_.Send(to, stamped);
        return;
    }
    if (std::holds_alternative<InstallSnapshotRequest>(message)) {
        NodeCounters::Add(node_.counters().snapshot_chunks_sent);
    }
    transport_.Send(to, message);
}

void RaftNode::DispatchAndSend(const HandleResult& result) {
    // M5: a follower the log can no longer bring up to date gets a snapshot.
    for (const NodeId peer : result.snapshot_needed) {
        if (transfers_.count(peer) == 0) StartSnapshotTransferLocked(peer);
    }
    for (const auto& out : result.messages) {
        if (out.to == kBroadcast) {
            for (const auto& [peer_id, addr] : config_.peers) {
                (void)addr;
                SendTo(peer_id, out.message);
            }
        } else {
            SendTo(out.to, out.message);
        }
    }
}

void RaftNode::ResetElectionTimerIfWarranted(const Event& event, const HandleResult& result) {
    // Phase 5 (M1b), Raft Figure 2: any AppendEntries from the leader of our
    // CURRENT term restarts the timer, whether or not it passed the log
    // check. A failed check means our log is behind, not that the leader is
    // gone. Before, only a successful one counted, so a follower that was far
    // behind could time out while the leader was still backing up next_index
    // and depose a healthy leader (test/integration/timer_reset_test.cpp).
    // A request from an older term does not count: its sender is not leader.
    if (const auto* ae = std::get_if<Received<AppendEntriesRequest>>(&event)) {
        if (ae->message.term == node_.state().current_term &&
            node_.state().role == Role::kFollower) {
            election_timer_.reset(LocalNow());
            return;
        }
    }
    // M5: a snapshot chunk from the current leader counts the same way.
    if (const auto* is = std::get_if<Received<InstallSnapshotRequest>>(&event)) {
        if (is->message.term == node_.state().current_term && node_.state().role == Role::kFollower) {
            election_timer_.reset(LocalNow());
            return;
        }
    }
    for (const auto& out : result.messages) {
        if (const auto* vr = std::get_if<RequestVoteResponse>(&out.message)) {
            if (vr->vote_granted) {
                election_timer_.reset(LocalNow());
                return;
            }
        }
        if (const auto* ar = std::get_if<AppendEntriesResponse>(&out.message)) {
            if (ar->success) {
                election_timer_.reset(LocalNow());
                return;
            }
        }
    }
}

void RaftNode::UpdateKnownLeader(const Event& event, const HandleResult& result) {
    const Role role = node_.state().role;

    if (role == Role::kCandidate) {
        known_leader_.reset();
        return;
    }
    if (role == Role::kLeader) {
        known_leader_ = config_.self_id;
        return;
    }

    if (const auto* received = std::get_if<Received<AppendEntriesRequest>>(&event)) {
        for (const auto& out : result.messages) {
            if (const auto* resp = std::get_if<AppendEntriesResponse>(&out.message)) {
                if (resp->success) {
                    known_leader_ = received->message.leader_id;
                }
            }
        }
    }
    if (const auto* received = std::get_if<Received<InstallSnapshotRequest>>(&event)) {
        if (result.snapshot_chunk_accepted) known_leader_ = received->message.leader_id;  // M5
    }
}

AppendEntriesRequest RaftNode::BuildHeartbeatFor(NodeId peer) {
    const RaftState& state = node_.state();

    AppendEntriesRequest req;
    req.term = state.current_term;
    req.leader_id = state.self_id;
    req.leader_commit = state.commit_index;

    const auto it = state.next_index.find(peer);
    const auto m = state.match_index.find(peer);
    if (it != state.next_index.end() && it->second <= state.log.base_index()) {
        // M5: this peer needs entries the log no longer holds, and gets a
        // snapshot instead. The heartbeat is an empty request at index 0:
        // it always passes the follower's log check, and its reply (match 0)
        // moves nothing.
        req.prev_log_index = 0;
        req.prev_log_term = 0;
    } else if (it != state.next_index.end() && m != state.match_index.end() &&
        state.in_flight.count(peer) > 0) {
        // M3c follow-up: a request with entries is in flight to this peer.
        // Resending that batch in every heartbeat sent each entry 1.5x on
        // its own under F_FULLFSYNC, and up to 7-8x together with
        // overlapping batches (docs/phase5/throughput.md).
        // Resend only once the peer has made no progress for two heartbeat
        // intervals; until then, an empty heartbeat at what it is known to
        // hold (it keeps the leader's authority and commit index flowing).
        const TimePoint now = LocalNow();
        PeerProgress& p = peer_progress_[peer];
        if (p.match != m->second || p.since == TimePoint{}) {
            p.match = m->second;
            p.since = now;
        }
        if (now - p.since >= 2 * config_.heartbeat_interval) {
            p.since = now;  // the next resend, if needed, after another wait
            req = build_append_entries(state, it->second);
        } else if (m->second < state.log.base_index()) {
            req.prev_log_index = 0;  // M5: the term at match_index is compacted away
            req.prev_log_term = 0;
        } else {
            req.prev_log_index = m->second;
            req.prev_log_term = state.log.term_at(m->second);
        }
    } else if (it != state.next_index.end()) {
        // M3c: a batch from next_index, the same one the core would send.
        req = build_append_entries(state, it->second);
    } else {
        req.prev_log_index = state.log.last_index();
        req.prev_log_term = state.log.last_term();
    }
    return req;
}

void RaftNode::OnMessage(NodeId from, const Message& message) {
    if (ShouldDrop(from, message, /*outgoing=*/false)) return;  // fault injection

    const Event event = std::visit(
        [](const auto& msg) -> Event {
            using T = std::decay_t<decltype(msg)>;
            return Received<T>{msg};
        },
        message);

    HandleResult result;
    HandleResult noop_to_send;
    std::vector<std::pair<NodeId, AppendEntriesRequest>> read_round_to_send;
    {
        std::lock_guard<std::mutex> lock(node_mutex_);
        const auto durable = node_.Handle(from, event, cluster_size_);
        if (!durable.persisted) {
            return;
        }
        ResetElectionTimerIfWarranted(event, durable.result);
        UpdateKnownLeader(event, durable.result);
        if (const auto* snap = std::get_if<Received<InstallSnapshotResponse>>(&event)) {
            OnSnapshotResponseLocked(from, snap->message);  // M5: before a new transfer may start below
        }
        if (durable.result.became_leader) {
            transfers_.clear();  // M5: nothing carries over from an earlier term
            // ReadIndex: acks from earlier terms prove nothing about this one.
            read_rounds_.ResetAcks();
            // Flag #2 fix: a new leader immediately appends an entry of its
            // own term so that older entries can become committed and applied.
            noop_to_send = AppendLeaderNoopLocked();
        }
        // ReadIndex: any reply in our CURRENT term (success or not) shows the
        // follower had not moved to a later term when it answered.
        if (const auto* ack = std::get_if<Received<AppendEntriesResponse>>(&event)) {
            if (!ack->message.success) NodeCounters::Add(node_.counters().append_entries_rejected);
            const RaftState& st = node_.state();
            if (st.role == Role::kLeader && ack->message.term == st.current_term) {
                read_rounds_.OnAck(from, ack->message.read_round);
                // Batching: reads that queued behind a round now confirmed
                // share one broadcast of the next round.
                if (read_rounds_.ShouldBroadcast(cluster_size_, /*force=*/false)) {
                    read_round_to_send = StartReadRoundLocked();
                }
            }
        }
        result = durable.result;
        state_changed_cv_.notify_all();  // Step 9c — see design notes §3.2
        // M3c: sent under node_mutex_, so messages to a peer are queued in
        // the order the log changed, and the per-peer FIFO keeps that order.
        DispatchAndSend(result);
        DispatchAndSend(noop_to_send);
        for (const auto& [peer_id, req] : read_round_to_send) SendTo(peer_id, req);
    }
}

HandleResult RaftNode::AppendLeaderNoopLocked() {
    have_barrier_ = false;
    const auto noop = node_.ProposeNoop();
    if (!noop.persisted || !noop.result.accepted) return HandleResult{};
    have_barrier_ = true;
    barrier_term_ = node_.state().current_term;
    barrier_index_ = noop.result.index;
    return noop.result.to_send;
}

std::vector<std::pair<NodeId, AppendEntriesRequest>> RaftNode::StartReadRoundLocked() {
    read_round_stamp_ = read_rounds_.StartBroadcast();
    NodeCounters::Add(node_.counters().read_rounds);
    std::vector<std::pair<NodeId, AppendEntriesRequest>> out;
    for (const auto& [peer_id, addr] : config_.peers) {
        (void)addr;
        out.emplace_back(peer_id, BuildHeartbeatFor(peer_id));
    }
    last_heartbeat_sent_ = LocalNow();  // this broadcast is a heartbeat too
    return out;
}

void RaftNode::StartSnapshotTransferLocked(NodeId peer) {
    namespace fs = std::filesystem;
    auto snap = node_.LatestSnapshot();
    if (!snap) {
        std::fprintf(stderr, "raft node %u: peer %u needs a snapshot and there is none\n",
                     static_cast<unsigned>(config_.self_id), static_cast<unsigned>(peer));
        return;
    }
    SnapshotTransfer t;
    for (const SnapshotFile& f : snap->meta.files) t.files.push_back(f.name);
    t.files.push_back("MANIFEST");  // last: the follower installs on it
    const std::uint64_t chunk = std::max<std::uint64_t>(1, config_.snapshot_chunk_bytes);
    for (std::size_t i = 0; i < t.files.size(); ++i) {
        std::error_code ec;
        const std::uint64_t size = i + 1 < t.files.size()
                                       ? snap->meta.files[i].size
                                       : static_cast<std::uint64_t>(fs::file_size(snap->dir + "/MANIFEST", ec));
        if (ec) return;
        std::uint64_t offset = 0;
        do {  // at least one chunk per file, even an empty one
            const std::uint64_t length = std::min(chunk, size - offset);
            t.chunks.push_back(SnapshotTransfer::Chunk{i, offset, length, offset + length == size});
            offset += length;
        } while (offset < size);
    }
    t.snap = std::move(*snap);
    transfers_[peer] = std::move(t);
    SendSnapshotChunkLocked(peer, 0);
}

void RaftNode::SendSnapshotChunkLocked(NodeId peer, std::uint64_t seq) {
    auto it = transfers_.find(peer);
    if (it == transfers_.end()) return;
    SnapshotTransfer& t = it->second;
    if (seq >= t.chunks.size()) seq = 0;  // the follower lost track: start over
    const SnapshotTransfer::Chunk& c = t.chunks[seq];
    InstallSnapshotRequest req;
    req.term = node_.state().current_term;
    req.leader_id = config_.self_id;
    req.last_included_index = t.snap.meta.last_included_index;
    req.last_included_term = t.snap.meta.last_included_term;
    req.seq = seq;
    req.file_name = t.files[c.file];
    req.file_done = c.file_done;
    req.done_all = seq + 1 == t.chunks.size();
    req.data.resize(c.length);
    std::ifstream in(t.snap.dir + "/" + req.file_name, std::ios::binary);
    in.seekg(static_cast<std::streamoff>(c.offset));
    in.read(req.data.data(), static_cast<std::streamsize>(c.length));
    if (!in || static_cast<std::uint64_t>(in.gcount()) != c.length) {
        // The snapshot was pruned (two newer ones exist): send the newest.
        transfers_.erase(it);
        StartSnapshotTransferLocked(peer);
        return;
    }
    t.in_flight_seq = seq;
    t.sent_at = LocalNow();
    SendTo(peer, req);
}

void RaftNode::OnSnapshotResponseLocked(NodeId from, const InstallSnapshotResponse& resp) {
    const RaftState& st = node_.state();
    auto it = transfers_.find(from);
    if (st.role != Role::kLeader || resp.term != st.current_term || it == transfers_.end()) return;
    SnapshotTransfer& t = it->second;
    // Only the reply to the chunk in flight moves the transfer: late copies
    // of earlier replies would otherwise send chunks twice.
    if (resp.last_included_index != t.snap.meta.last_included_index || resp.seq != t.in_flight_seq) return;
    if (resp.installed) {
        transfers_.erase(it);  // the core has moved next_index past it
        return;
    }
    SendSnapshotChunkLocked(from, resp.next_seq);
}

void RaftNode::MaintainSnapshotTransfersLocked(TimePoint now) {
    // A peer whose next entry is compacted away may never send the rejection
    // that would report it: if its last request was lost while it was down,
    // it is still "in flight", and heartbeats to it (at index 0, see
    // BuildHeartbeatFor) always succeed. So look, every heartbeat round.
    const RaftState& st = node_.state();
    for (const auto& [peer, next] : st.next_index) {
        if (next <= st.log.base_index() && transfers_.count(peer) == 0) StartSnapshotTransferLocked(peer);
    }
    std::vector<std::pair<NodeId, std::uint64_t>> stalled;
    for (const auto& [peer, t] : transfers_) {
        if (now - t.sent_at >= 10 * config_.heartbeat_interval) stalled.emplace_back(peer, t.in_flight_seq);
    }
    for (const auto& [peer, seq] : stalled) SendSnapshotChunkLocked(peer, seq);
}

bool RaftNode::ReadBarrierPassedLocked() const {
    const RaftState& state = node_.state();
    return have_barrier_ && state.role == Role::kLeader && state.current_term == barrier_term_ &&
           state.commit_index >= barrier_index_ && state.last_applied >= barrier_index_;
}

void RaftNode::DrivingLoop() {
    while (running_) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        if (!running_) break;

        const TimePoint now = LocalNow();

        std::vector<std::pair<NodeId, AppendEntriesRequest>> heartbeats;
        bool maybe_election_timeout = false;

        {
            std::lock_guard<std::mutex> lock(node_mutex_);
            if (node_.state().role == Role::kLeader) {
                if (now - last_heartbeat_sent_ >= config_.heartbeat_interval) {
                    // ReadIndex: if reads wait for a round not yet sent (the
                    // previous one's acks may have been lost), this heartbeat
                    // starts it.
                    if (read_rounds_.ShouldBroadcast(cluster_size_, /*force=*/true)) {
                        read_round_stamp_ = read_rounds_.StartBroadcast();
                        NodeCounters::Add(node_.counters().read_rounds);
                    }
                    for (const auto& [peer_id, addr] : config_.peers) {
                        (void)addr;
                        heartbeats.emplace_back(peer_id, BuildHeartbeatFor(peer_id));
                    }
                    last_heartbeat_sent_ = now;
                }
            } else if (election_timer_.has_expired(now)) {
                maybe_election_timeout = true;
            }
            if (node_.state().role == Role::kLeader) {
                MaintainSnapshotTransfersLocked(now);  // M5
            } else {
                transfers_.clear();
            }
            for (const auto& [peer_id, req] : heartbeats) SendTo(peer_id, req);  // M3c: in order
        }

        if (maybe_election_timeout) {
            HandleResult result;
            HandleResult noop_to_send;
            {
                std::lock_guard<std::mutex> lock(node_mutex_);
                if (node_.state().role != Role::kLeader && election_timer_.has_expired(now)) {
                    const Event event = ElectionTimeout{};
                    const auto durable = node_.Handle(config_.self_id, event, cluster_size_);
                    if (durable.persisted) {
                        election_timer_.reset(now);
                        UpdateKnownLeader(event, durable.result);
                        // Phase 5 (M1a): a single-node group wins its election
                        // right here, on the timeout, not on a vote response.
                        // It needs the same new-leader steps as OnMessage.
                        if (durable.result.became_leader) {
                            transfers_.clear();  // M5
                            read_rounds_.ResetAcks();
                            noop_to_send = AppendLeaderNoopLocked();
                        }
                        result = durable.result;
                        state_changed_cv_.notify_all();  // Step 9c
                        DispatchAndSend(result);  // M3c: under node_mutex_
                        DispatchAndSend(noop_to_send);
                    }
                }
            }
        }
    }
}

PersistentRaftNode::DurableProposeResult RaftNode::ProposePut(ClientId client_id,
                                                               SequenceNum sequence_num,
                                                               const std::string& key,
                                                               const std::string& value) {
    PersistentRaftNode::DurableProposeResult durable;
    HandleResult to_send;
    bool should_send = false;
    {
        std::lock_guard<std::mutex> lock(node_mutex_);
        durable = node_.ProposePut(client_id, sequence_num, key, value);
        if (durable.persisted && durable.result.accepted) {
            to_send = durable.result.to_send;
            should_send = true;
        }
        state_changed_cv_.notify_all();
        if (should_send) DispatchAndSend(to_send);  // M3c: under node_mutex_
    }
    return durable;
}

PersistentRaftNode::DurableProposeResult RaftNode::ProposeDelete(ClientId client_id,
                                                                  SequenceNum sequence_num,
                                                                  const std::string& key) {
    PersistentRaftNode::DurableProposeResult durable;
    HandleResult to_send;
    bool should_send = false;
    {
        std::lock_guard<std::mutex> lock(node_mutex_);
        durable = node_.ProposeDelete(client_id, sequence_num, key);
        if (durable.persisted && durable.result.accepted) {
            to_send = durable.result.to_send;
            should_send = true;
        }
        state_changed_cv_.notify_all();
        if (should_send) DispatchAndSend(to_send);  // M3c: under node_mutex_
    }
    return durable;
}

// Step 9c: shared wait logic — see design notes §3.1/§3.3.
RaftNode::ProposeWaitResult RaftNode::WaitForCommit(
    Term proposed_term, LogIndex proposed_index, Duration timeout,
    PersistentRaftNode::DurableProposeResult durable) {
    ProposeWaitResult result;
    result.durable = std::move(durable);

    std::unique_lock<std::mutex> lock(node_mutex_);
    const bool predicate_met = state_changed_cv_.wait_for(lock, timeout, [&] {
        return (node_.state().current_term == proposed_term &&
               node_.state().commit_index >= proposed_index) ||
               node_.state().role != Role::kLeader ||
               node_.state().current_term != proposed_term;
    });

    if (node_.state().current_term == proposed_term &&
        node_.state().commit_index >= proposed_index) {
        result.committed = true;
    } else if (!predicate_met) {
        result.timed_out = true;
    } else {
        result.lost_leadership = true;
    }
    return result;
}

RaftNode::ProposeWaitResult RaftNode::ProposeDeferredAndWait(
    const std::function<PersistentRaftNode::DurableProposeResult()>& propose_locked,
    Duration timeout) {
    PersistentRaftNode::DurableProposeResult durable;
    Term proposed_term = 0;
    LogIndex proposed_index = 0;
    {
        std::lock_guard<std::mutex> lock(node_mutex_);
        // M3b, group commit: write the entry now, fsync it below, outside
        // node_mutex_, so other proposals, acks and heartbeats are not held
        // up behind this fsync and one fsync can cover many proposals.
        node_.SetDeferLeaderFsync(true);
        durable = propose_locked();
        node_.SetDeferLeaderFsync(false);
        if (!durable.persisted || !durable.result.accepted) {
            ProposeWaitResult result;
            result.durable = std::move(durable);
            return result;  // nothing to wait for — not leader, or the write failed
        }
        proposed_term = node_.state().current_term;
        proposed_index = durable.result.index;
        state_changed_cv_.notify_all();
        // Followers get the entry before our own fsync has finished (Raft
        // thesis §10.2.1); the commit rule counts our copy only once it is
        // durable. Sent under node_mutex_ (M3c): in log order.
        DispatchAndSend(durable.result.to_send);
    }

    if (node_.SyncLog()) {
        HandleResult committed;
        {
            std::lock_guard<std::mutex> lock(node_mutex_);
            committed = node_.OnLogDurable(cluster_size_);
            state_changed_cv_.notify_all();
            DispatchAndSend(committed);
        }
    } else {
        // Our copy is not durable, so we never count it; the entry can still
        // commit on the followers' acks alone.
        std::fprintf(stderr, "RaftNode %u: fsync of the Raft log failed\n", config_.self_id);
    }

    return WaitForCommit(proposed_term, proposed_index, timeout, std::move(durable));
}

RaftNode::ProposeWaitResult RaftNode::ProposePutAndWait(ClientId client_id,
                                                         SequenceNum sequence_num,
                                                         const std::string& key,
                                                         const std::string& value,
                                                         Duration timeout) {
    return ProposeDeferredAndWait(
        [&] { return node_.ProposePut(client_id, sequence_num, key, value); }, timeout);
}

RaftNode::ProposeWaitResult RaftNode::ProposePutIfNewerAndWait(ClientId client_id,
                                                                 SequenceNum sequence_num,
                                                                 const std::string& key,
                                                                 std::uint64_t version,
                                                                 const std::string& value,
                                                                 Duration timeout) {
    return ProposeDeferredAndWait(
        [&] { return node_.ProposePutIfNewer(client_id, sequence_num, key, version, value); },
        timeout);
}

RaftNode::ProposeWaitResult RaftNode::ProposeDeleteAndWait(ClientId client_id,
                                                            SequenceNum sequence_num,
                                                            const std::string& key,
                                                            Duration timeout) {
    return ProposeDeferredAndWait([&] { return node_.ProposeDelete(client_id, sequence_num, key); },
                                  timeout);
}

bool RaftNode::Get(const std::string& key, std::string* out_value) {
    std::lock_guard<std::mutex> lock(node_mutex_);
    return node_.Get(key, out_value);
}

RaftNode::ReadResult RaftNode::GetFromLeader(const std::string& key, Duration timeout) {
    ReadResult out;
    const TimePoint deadline = Clock::now() + timeout;
    std::unique_lock<std::mutex> lock(node_mutex_);

    // 1. Flag #2: wait until this leader's election no-op is applied.
    state_changed_cv_.wait_until(lock, deadline, [&] {
        return !running_.load() || node_.state().role != Role::kLeader || ReadBarrierPassedLocked();
    });
    if (!running_.load() || node_.state().role != Role::kLeader) {
        out.status = ReadStatus::kNotLeader;
        return out;
    }
    if (!ReadBarrierPassedLocked()) {
        out.status = ReadStatus::kNotReady;
        return out;
    }

    // 2. ReadIndex: remember the commit index now, then get this term's
    // leadership confirmed by a majority with a round started after now.
    const Term read_term = node_.state().current_term;
    const LogIndex read_index = node_.state().commit_index;
    const std::uint64_t target_round = read_rounds_.RequestRound();
    if (read_rounds_.ShouldBroadcast(cluster_size_, /*force=*/false)) {
        const auto to_send = StartReadRoundLocked();
        for (const auto& [peer_id, req] : to_send) SendTo(peer_id, req);  // M3c: under node_mutex_
    }
    // Otherwise a round is in flight; this read rides on the next one, sent
    // when that one is confirmed (OnMessage) or by the heartbeat tick.

    const auto still_leader = [&] {
        return running_.load() && node_.state().role == Role::kLeader &&
               node_.state().current_term == read_term;
    };
    const auto safe_to_read = [&] {
        return read_rounds_.Confirmed(cluster_size_) >= target_round &&
               node_.state().last_applied >= read_index;
    };
    state_changed_cv_.wait_until(lock, deadline, [&] { return !still_leader() || safe_to_read(); });
    if (!still_leader()) {
        out.status = ReadStatus::kNotLeader;
        return out;
    }
    if (!safe_to_read()) {
        out.status = ReadStatus::kNotReady;
        return out;
    }

    // 3. Serve from the local state machine, which now holds every write
    // acknowledged before the read arrived.
    std::string value;
    if (node_.Get(key, &value)) {
        out.status = ReadStatus::kFound;
        out.value = std::move(value);
    } else {
        out.status = ReadStatus::kNotFound;
    }
    return out;
}

Role RaftNode::CurrentRole() {
    std::lock_guard<std::mutex> lock(node_mutex_);
    return node_.state().role;
}

RaftNode::LeaderHint RaftNode::KnownLeaderHint() {
    std::lock_guard<std::mutex> lock(node_mutex_);
    LeaderHint hint;
    hint.leader_id = known_leader_;
    if (known_leader_.has_value() && *known_leader_ != config_.self_id) {
        const auto it = config_.peers.find(*known_leader_);
        if (it != config_.peers.end()) hint.address = it->second;
    }
    return hint;
}

}  // namespace raft