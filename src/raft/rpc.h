#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace raft {

using NodeId = std::uint32_t;
using Term = std::uint64_t;
using LogIndex = std::uint64_t;

// One entry of the replicated log. The index is implied by position on the
// wire (see the design notes), so it is not stored here.
// NOTE: this project pins C++17, where defaulted comparison operators
// (`= default` on operator==) are not available — that's a C++20 feature.
// Each struct below defines operator== explicitly instead. Keep these in
// sync by hand if you add a field.

struct LogEntry {
    Term term = 0;
    std::string command;

    bool operator==(const LogEntry& o) const {
        return term == o.term && command == o.command;
    }
};

struct RequestVoteRequest {
    Term term = 0;
    NodeId candidate_id = 0;
    LogIndex last_log_index = 0;
    Term last_log_term = 0;

    bool operator==(const RequestVoteRequest& o) const {
        return term == o.term && candidate_id == o.candidate_id &&
               last_log_index == o.last_log_index &&
               last_log_term == o.last_log_term;
    }
};

struct RequestVoteResponse {
    Term term = 0;
    bool vote_granted = false;

    bool operator==(const RequestVoteResponse& o) const {
        return term == o.term && vote_granted == o.vote_granted;
    }
};

struct AppendEntriesRequest {
    Term term = 0;
    NodeId leader_id = 0;
    LogIndex prev_log_index = 0;
    Term prev_log_term = 0;
    std::vector<LogEntry> entries;  // empty entries == heartbeat
    LogIndex leader_commit = 0;
    // ReadIndex (flag B fix). The leader's read round at the moment this
    // request was sent; the follower echoes it in its response. Lets the
    // leader tell which replies answer requests sent AFTER a read arrived.
    // See raft/read_index.h. Has no effect on log replication.
    std::uint64_t read_round = 0;

    bool operator==(const AppendEntriesRequest& o) const {
        return term == o.term && leader_id == o.leader_id &&
               prev_log_index == o.prev_log_index &&
               prev_log_term == o.prev_log_term && entries == o.entries &&
               leader_commit == o.leader_commit && read_round == o.read_round;
    }
};

struct AppendEntriesResponse {
    Term term = 0;
    bool success = false;
    // Bug D fix. Meaningful only when success == true: the highest log index
    // this follower has VERIFIED to be identical to the leader's log, i.e.
    // prev_log_index + entries.size() of the request being answered. It is
    // NOT the follower's own last index (the follower may hold extra,
    // unverified entries beyond that point). An empty heartbeat therefore
    // reports prev_log_index, never prev_log_index + 1. The leader uses this
    // value instead of guessing what the request carried.
    // Always 0 on a failure reply.
    LogIndex match_index = 0;
    // ReadIndex (flag B fix): the request's read_round, echoed unchanged on
    // success AND on failure (a failed log check still proves the follower
    // is in this term).
    std::uint64_t read_round = 0;

    bool operator==(const AppendEntriesResponse& o) const {
        return term == o.term && success == o.success &&
               match_index == o.match_index && read_round == o.read_round;
    }
};

// Phase 5 (M5). A leader sends a snapshot to a follower whose next entry
// it no longer holds in its log. The snapshot (its SSTables, then its
// MANIFEST) goes as a numbered sequence of chunks, one in flight at a time.
// The follower takes only the chunk numbered `next_seq` of what it has
// staged, and a chunk with seq 0 starts the staging over; it always replies
// with the seq it wants next. So a lost, duplicated or reordered chunk, or a
// follower that restarted, all come down to "send chunk next_seq again".
struct InstallSnapshotRequest {
    Term term = 0;
    NodeId leader_id = 0;
    LogIndex last_included_index = 0;
    Term last_included_term = 0;
    std::uint64_t seq = 0;   // this chunk's number, from 0
    std::string file_name;   // a file of the snapshot directory
    std::string data;        // the next bytes of that file
    bool file_done = false;  // the last chunk of file_name
    bool done_all = false;   // the last chunk of the snapshot (of its MANIFEST)

    bool operator==(const InstallSnapshotRequest& o) const {
        return term == o.term && leader_id == o.leader_id &&
               last_included_index == o.last_included_index &&
               last_included_term == o.last_included_term && seq == o.seq &&
               file_name == o.file_name && data == o.data && file_done == o.file_done &&
               done_all == o.done_all;
    }
};

struct InstallSnapshotResponse {
    Term term = 0;
    LogIndex last_included_index = 0;  // of the request answered
    std::uint64_t seq = 0;             // of the request answered
    std::uint64_t next_seq = 0;        // the chunk the follower wants next
    // The follower now holds the snapshot (or had already committed past
    // it): the leader may continue from last_included_index + 1.
    bool installed = false;

    bool operator==(const InstallSnapshotResponse& o) const {
        return term == o.term && last_included_index == o.last_included_index && seq == o.seq &&
               next_seq == o.next_seq && installed == o.installed;
    }
};

// New types are appended, so the existing ones keep their type bytes.
using Message = std::variant<RequestVoteRequest, RequestVoteResponse,
                             AppendEntriesRequest, AppendEntriesResponse,
                             InstallSnapshotRequest, InstallSnapshotResponse>;

// Frame header is a u32 length. Largest payload (type byte + fields) we accept.
inline constexpr std::size_t kFrameHeaderBytes = 4;
inline constexpr std::uint32_t kMaxFramePayload = 64u * 1024u * 1024u;

// Serialize a message into one complete frame.
// Throws std::length_error if the message exceeds kMaxFramePayload.
std::string encode_frame(const Message& msg);

enum class DecodeStatus {
    kOk,        // a complete frame was decoded; `consumed` bytes are used
    kNeedMore,  // buffer holds a valid prefix; read more bytes and retry
    kCorrupt,   // bytes cannot be a valid frame; the stream is unrecoverable
};

struct DecodeResult {
    DecodeStatus status = DecodeStatus::kNeedMore;
    std::optional<Message> message;
    std::size_t consumed = 0;  // bytes used from the front of the buffer, kOk only
};

// Try to decode one frame from the front of `buf`.
// Never throws, never reads past `buf`, never allocates more than the
// frame's declared payload size.
DecodeResult decode_frame(std::string_view buf);

}  // namespace raft