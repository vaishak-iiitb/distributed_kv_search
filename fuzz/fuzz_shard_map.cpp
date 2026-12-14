// ShardMap::Decode (the metadata group's stored map) and ParseMapFile
// (kv_admin's input) on arbitrary text.
// Properties: a decoded map that validates re-encodes and decodes to the
// same map; a parsed map file that validates formats and parses back to
// the same map.
#include <cstddef>
#include <cstdint>
#include <string>

#include "fuzz_util.h"
#include "sharding/shard_map.h"
#include "sharding/topology_text.h"

using sharding::DecodeStatus;
using sharding::ShardMap;

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    const std::string text(reinterpret_cast<const char*>(data), size);

    ShardMap m;
    if (ShardMap::Decode(text, &m) == DecodeStatus::kOk && m.Validate()) {
        const std::string enc = m.Encode();
        ShardMap m2;
        FUZZ_CHECK(ShardMap::Decode(enc, &m2) == DecodeStatus::kOk);
        FUZZ_CHECK(m2.Validate());
        FUZZ_CHECK(m2.Encode() == enc);
        FUZZ_CHECK(sharding::SameKeyOwnership(m, m2));
    }

    ShardMap f;
    std::string err;
    if (sharding::ParseMapFile(text, &f, &err) && f.Validate()) {
        const std::string formatted = sharding::FormatMapFile(f);
        ShardMap f2;
        FUZZ_CHECK(sharding::ParseMapFile(formatted, &f2, &err));
        FUZZ_CHECK(f2.Encode() == f.Encode());
    }
    return 0;
}
