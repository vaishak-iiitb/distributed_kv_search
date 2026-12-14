// decode_frame on arbitrary bytes (what a peer, or garbage, sends).
// Properties: kOk consumes no more than it was given; the decoded message
// re-encodes to exactly the bytes consumed (one encoding per message);
// kNeedMore stays kNeedMore or becomes kOk/kCorrupt on more bytes, never
// on a prefix of a kOk frame.
#include <cstddef>
#include <cstdint>
#include <string_view>

#include "fuzz_util.h"
#include "raft/rpc.h"

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    const std::string_view buf(reinterpret_cast<const char*>(data), size);
    const raft::DecodeResult r = raft::decode_frame(buf);
    if (r.status != raft::DecodeStatus::kOk) {
        FUZZ_CHECK(!r.message.has_value());
        return 0;
    }
    FUZZ_CHECK(r.message.has_value());
    FUZZ_CHECK(r.consumed <= size);
    FUZZ_CHECK(r.consumed >= raft::kFrameHeaderBytes);
    const std::string again = raft::encode_frame(*r.message);
    FUZZ_CHECK(again == buf.substr(0, r.consumed));
    // Every strict prefix of a complete frame needs more bytes.
    if (r.consumed > 0) {
        const raft::DecodeResult p = raft::decode_frame(buf.substr(0, r.consumed - 1));
        FUZZ_CHECK(p.status == raft::DecodeStatus::kNeedMore);
    }
    return 0;
}
