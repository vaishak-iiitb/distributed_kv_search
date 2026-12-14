// PersistedLogStore::Replay on an arbitrary log file (a crash can leave any
// tail; a disk can corrupt anything).
// Properties:
//  - replaying twice gives the same entries (replay does not change the file);
//  - Bug I: after replay, an appended record is read back by the next
//    replay, right after the entries already there (a torn tail is cut
//    before new records are written);
//  - no allocation larger than the file (libFuzzer's -malloc_limit_mb).
#include <cstddef>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include "fuzz_util.h"
#include "raft/persistence.h"

using Entries = std::vector<std::pair<raft::Term, std::string>>;

static Entries ReplayAll(const std::string& path, raft::LogIndex* base) {
    raft::PersistedLogStore store(path);
    Entries out;
    store.Replay([&](raft::Term t, const std::string& c) { out.emplace_back(t, c); });
    *base = store.base_index();
    return out;
}

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    static const std::string path = fuzz::ScratchPath("raft.log");
    fuzz::WriteFile(path, std::string(reinterpret_cast<const char*>(data), size));

    raft::LogIndex base1 = 0, base2 = 0, base3 = 0;
    const Entries first = ReplayAll(path, &base1);
    const Entries second = ReplayAll(path, &base2);
    FUZZ_CHECK(first == second);
    FUZZ_CHECK(base1 == base2);

    {
        raft::PersistedLogStore store(path);
        store.Replay([](raft::Term, const std::string&) {});
        FUZZ_CHECK(store.Append(7, "appended-after-replay"));
    }
    Entries expected = first;
    expected.emplace_back(7, "appended-after-replay");
    FUZZ_CHECK(ReplayAll(path, &base3) == expected);
    FUZZ_CHECK(base3 == base1);
    return 0;
}
