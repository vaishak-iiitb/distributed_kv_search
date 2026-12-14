// decode_command on arbitrary bytes (a log entry's payload).
// Property: a decoded command re-encodes to the same bytes.
#include <cstddef>
#include <cstdint>
#include <string>

#include "fuzz_util.h"
#include "raft/command.h"

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    const std::string bytes(reinterpret_cast<const char*>(data), size);
    const auto cmd = raft::decode_command(bytes);
    if (!cmd) return 0;
    FUZZ_CHECK(!raft::is_noop_command(bytes));
    FUZZ_CHECK(raft::encode_command(*cmd) == bytes);
    return 0;
}
