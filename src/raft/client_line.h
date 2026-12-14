#pragma once

// Phase 5 (M6): the client line protocol's parser, out of
// ClientServer::HandleLine so it can be fuzzed without a RaftNode.
//
//   STATS | LEADER | GET <key>
//   PUT <client_id> <seq> <key> [<value>]
//   PUTV <client_id> <seq> <key> <version> [<value>]
//   DELETE <client_id> <seq> <key>
//
// Tokens are separated by whitespace; the value is the rest of the line
// after ONE separating space (it may contain spaces, and may be empty).

#include <cstdint>
#include <string>

#include "raft/command.h"

namespace raft {

struct ClientRequest {
    enum class Verb { kStats, kLeader, kGet, kPut, kPutV, kDelete, kInvalid };
    Verb verb = Verb::kInvalid;
    // kInvalid: the complete reply line, e.g. "ERROR malformed PUT\n".
    std::string error;
    ClientId client_id = 0;
    SequenceNum sequence_num = 0;
    std::string key;
    std::uint64_t version = 0;  // kPutV
    std::string value;          // kPut, kPutV
};

ClientRequest ParseClientLine(const std::string& line);

// A line that ParseClientLine turns back into `req` (no trailing newline).
// `req.verb` must not be kInvalid.
std::string FormatClientLine(const ClientRequest& req);

}  // namespace raft
