// The storage WAL's recovery on an arbitrary file (KVEngine reopens its
// latest wal_<n>.log, replays it, then keeps appending to it).
// Properties:
//  - replaying twice gives the same records;
//  - after replay, an appended record is read back by the next replay,
//    right after the records already there (the same property as the Raft
//    log's Bug I; WalSync::kEveryWrite promises the standalone server that
//    an acknowledged write survives a crash);
//  - no allocation larger than the file.
#include <cstddef>
#include <cstdint>
#include <string>
#include <tuple>
#include <vector>

#include "fuzz_util.h"
#include "storage/wal.h"

using Records = std::vector<std::tuple<std::string, std::string, int>>;

static Records ReplayAll(const std::string& path) {
    Wal wal(path);
    Records out;
    wal.Replay([&](const WalRecord& r) {
        out.emplace_back(r.key, r.value, static_cast<int>(r.op_type));
    });
    return out;
}

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    static const std::string path = fuzz::ScratchPath("wal.log");
    fuzz::WriteFile(path, std::string(reinterpret_cast<const char*>(data), size));

    const Records first = ReplayAll(path);
    FUZZ_CHECK(ReplayAll(path) == first);

    {
        Wal wal(path);
        wal.Replay([](const WalRecord&) {});
        FUZZ_CHECK(wal.Append("appended", "after-replay", OpType::kPut));
    }
    Records expected = first;
    expected.emplace_back("appended", "after-replay", static_cast<int>(OpType::kPut));
    FUZZ_CHECK(ReplayAll(path) == expected);
    return 0;
}
