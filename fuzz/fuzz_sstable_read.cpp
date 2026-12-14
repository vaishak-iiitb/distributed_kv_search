// SSTable on an arbitrary file: open, Get, AllEntries.
// Properties: no crash, no out-of-bounds read, no allocation larger than
// the file (libFuzzer's -malloc_limit_mb); every key AllEntries returns is
// in the file.
#include <cstddef>
#include <cstdint>
#include <string>

#include "fuzz_util.h"
#include "storage/sstable.h"

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    static const std::string path = fuzz::ScratchPath("table.sst");
    const std::string bytes(reinterpret_cast<const char*>(data), size);
    fuzz::WriteFile(path, bytes);

    SSTable table(path);
    std::string value;
    table.Get("key", &value);
    table.Get("", &value);
    for (const MemtableEntry& e : table.AllEntries()) {
        if (!e.key.empty()) FUZZ_CHECK(bytes.find(e.key) != std::string::npos);
        FUZZ_CHECK(e.key.size() + e.value.size() <= size);
        if (table.Get(e.key, &value) == SSTableGetResult::kNotPresent) continue;
    }
    return 0;
}
