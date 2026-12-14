// ParseClientLine on arbitrary text (one client request line).
// Property: a request that parses formats back to a line that parses to the
// same request.
#include <cstddef>
#include <cstdint>
#include <string>

#include "fuzz_util.h"
#include "raft/client_line.h"

using raft::ClientRequest;

static bool Same(const ClientRequest& a, const ClientRequest& b) {
    return a.verb == b.verb && a.error == b.error && a.client_id == b.client_id &&
           a.sequence_num == b.sequence_num && a.key == b.key && a.version == b.version &&
           a.value == b.value;
}

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    const std::string line(reinterpret_cast<const char*>(data), size);
    const ClientRequest req = raft::ParseClientLine(line);
    if (req.verb == ClientRequest::Verb::kInvalid) {
        FUZZ_CHECK(req.error.rfind("ERROR ", 0) == 0);
        return 0;
    }
    FUZZ_CHECK(!req.key.empty() || req.verb == ClientRequest::Verb::kStats ||
               req.verb == ClientRequest::Verb::kLeader);
    const ClientRequest again = raft::ParseClientLine(raft::FormatClientLine(req));
    FUZZ_CHECK(Same(req, again));
    return 0;
}
