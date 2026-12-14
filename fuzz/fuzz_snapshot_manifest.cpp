// DecodeManifest on arbitrary text.
// Mode byte 0: the text as given (almost always rejected by the CRC check).
// Mode byte 1: the text plus a correct "crc" line, so the parser behind the
// CRC is reached.
// Property: a decoded manifest re-encodes and decodes to the same manifest,
// and no file name escapes the snapshot directory.
#include <cstddef>
#include <cstdint>
#include <string>

#include "fuzz_util.h"
#include "raft/snapshot.h"

static bool Same(const raft::SnapshotMeta& a, const raft::SnapshotMeta& b) {
    if (a.last_included_index != b.last_included_index ||
        a.last_included_term != b.last_included_term || a.dedup != b.dedup ||
        a.files.size() != b.files.size()) {
        return false;
    }
    for (std::size_t i = 0; i < a.files.size(); ++i) {
        if (a.files[i].name != b.files[i].name || a.files[i].size != b.files[i].size) return false;
    }
    return true;
}

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size == 0) return 0;
    std::string text(reinterpret_cast<const char*>(data) + 1, size - 1);
    if (data[0] & 1) {
        if (!text.empty() && text.back() != '\n') text += '\n';
        text += "crc " + std::to_string(raft::Crc32(text.data(), text.size())) + "\n";
    }
    const auto meta = raft::DecodeManifest(text);
    if (!meta) return 0;
    for (const raft::SnapshotFile& f : meta->files) {
        FUZZ_CHECK(!f.name.empty() && f.name.find('/') == std::string::npos);
        FUZZ_CHECK(f.name != "." && f.name != "..");
    }
    const auto again = raft::DecodeManifest(raft::EncodeManifest(*meta));
    FUZZ_CHECK(again.has_value());
    FUZZ_CHECK(Same(*meta, *again));
    return 0;
}
