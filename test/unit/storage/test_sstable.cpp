#include <cassert>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iterator>
#include <iostream>
#include <string>
#include <vector>
#include "storage/memtable.h"
#include "storage/sstable.h"

namespace {
const char* kSSTablePath = "test_sstable_scratch.sst";
const char* kWalPath = "test_sstable_wal_scratch.log";
}

int main() {
  std::remove(kSSTablePath);

  // --- Basic write + read round-trip, spanning multiple sparse index
  //     entries (kIndexInterval == 16, so use enough keys to exercise
  //     more than one index bucket and the linear-scan-forward path) ---
  {
    std::vector<MemtableEntry> entries;
    for (int i = 0; i < 50; i++) {
      char buf[16];
      std::snprintf(buf, sizeof(buf), "key%03d", i);  // zero-padded: sorts
                                                        // correctly as strings
      entries.push_back(
          MemtableEntry{buf, "value" + std::to_string(i), OpType::kPut});
    }

    assert(SSTable::WriteFromEntries(kSSTablePath, entries));

    SSTable sst(kSSTablePath);
    std::string v;

    // Found: first, middle, last — exercises different sparse index buckets
    assert(sst.Get("key000", &v) == SSTableGetResult::kFound &&
           v == "value0");
    assert(sst.Get("key025", &v) == SSTableGetResult::kFound &&
           v == "value25");
    assert(sst.Get("key049", &v) == SSTableGetResult::kFound &&
           v == "value49");

    // Not present: before range, between existing keys, after range
    assert(sst.Get("key000_before", &v) == SSTableGetResult::kNotPresent);
    assert(sst.Get("aaa_way_before_everything", &v) ==
           SSTableGetResult::kNotPresent);
    assert(sst.Get("zzz_way_after_everything", &v) ==
           SSTableGetResult::kNotPresent);
  }

  // --- Tombstones survive the round-trip correctly ---
  std::remove(kSSTablePath);
  {
    std::vector<MemtableEntry> entries = {
        MemtableEntry{"apple", "red", OpType::kPut},
        MemtableEntry{"banana", "yellow", OpType::kPut},
        MemtableEntry{"cherry", "", OpType::kDelete},
    };
    assert(SSTable::WriteFromEntries(kSSTablePath, entries));

    SSTable sst(kSSTablePath);
    std::string v;
    assert(sst.Get("apple", &v) == SSTableGetResult::kFound && v == "red");
    assert(sst.Get("cherry", &v) == SSTableGetResult::kDeleted);
    assert(sst.Get("durian", &v) == SSTableGetResult::kNotPresent);
  }

  // --- Empty SSTable (edge case: memtable flushed with zero entries) ---
  std::remove(kSSTablePath);
  {
    std::vector<MemtableEntry> empty;
    assert(SSTable::WriteFromEntries(kSSTablePath, empty));

    SSTable sst(kSSTablePath);
    std::string v;
    assert(sst.Get("anything", &v) == SSTableGetResult::kNotPresent);
  }

  // --- Integration: real Memtable -> AllSorted() -> SSTable, end to end ---
  std::remove(kSSTablePath);
  std::remove(kWalPath);
  {
    Memtable mt(kWalPath, /*size_threshold_bytes=*/1 << 20);
    assert(mt.Put("apple", "red"));
    assert(mt.Put("banana", "yellow"));
    assert(mt.Put("cherry", "dark red"));
    assert(mt.Delete("banana"));  // deleted after being written — tombstone
    assert(mt.Put("date", "brown"));

    auto entries = mt.AllSorted();
    // Sorted order check
    assert(entries[0].key == "apple");
    assert(entries[1].key == "banana");
    assert(entries[2].key == "cherry");
    assert(entries[3].key == "date");

    assert(SSTable::WriteFromEntries(kSSTablePath, entries));

    SSTable sst(kSSTablePath);
    std::string v;
    assert(sst.Get("apple", &v) == SSTableGetResult::kFound && v == "red");
    assert(sst.Get("banana", &v) == SSTableGetResult::kDeleted);
    assert(sst.Get("cherry", &v) == SSTableGetResult::kFound &&
           v == "dark red");
    assert(sst.Get("date", &v) == SSTableGetResult::kFound && v == "brown");
    assert(sst.Get("never_written", &v) == SSTableGetResult::kNotPresent);
  }

  // --- Phase 5 (M6), Bug K: a malformed file reads as an empty table
  //     (ok() false), never as garbage, a huge allocation or a crash.
  //     REQUIRE, not assert: RelWithDebInfo builds define NDEBUG. ---
  {
#define REQUIRE(cond)                                                     \
    do {                                                                  \
      if (!(cond)) {                                                      \
        std::fprintf(stderr, "%s:%d: REQUIRE failed: %s\n", __FILE__,     \
                     __LINE__, #cond);                                    \
        std::abort();                                                     \
      }                                                                   \
    } while (0)
    std::vector<MemtableEntry> entries;
    for (int i = 0; i < 40; ++i) {
      entries.push_back({"k" + std::to_string(100 + i), "v" + std::to_string(i), OpType::kPut});
    }
    REQUIRE(SSTable::WriteFromEntries(kSSTablePath, entries));
    std::string good;
    {
      std::ifstream in(kSSTablePath, std::ios::binary);
      good.assign(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    }
    auto write = [](const std::string& bytes) {
      std::ofstream out(kSSTablePath, std::ios::binary | std::ios::trunc);
      out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    };
    std::string v;
    {
      SSTable sst(kSSTablePath);
      REQUIRE(sst.ok());
      REQUIRE(sst.AllEntries().size() == entries.size());
      REQUIRE(sst.Get("k120", &v) == SSTableGetResult::kFound && v == "v20");
    }
    // Missing file, too short, cut anywhere, bad magic.
    std::remove(kSSTablePath);
    REQUIRE(!SSTable(kSSTablePath).ok());
    write("short");
    REQUIRE(!SSTable(kSSTablePath).ok());
    for (std::size_t cut = 1; cut < good.size(); cut += 7) {
      write(good.substr(0, good.size() - cut));
      SSTable sst(kSSTablePath);
      REQUIRE(!sst.ok());
      REQUIRE(sst.Get("k120", &v) == SSTableGetResult::kNotPresent);
      REQUIRE(sst.AllEntries().empty());
    }
    std::string bad = good;
    bad[bad.size() - 1] ^= 0x01;  // magic
    write(bad);
    REQUIRE(!SSTable(kSSTablePath).ok());
    // A zero-length bloom filter (MightContain used to divide by zero):
    // footer is index_offset u64, bloom_offset u64, magic u32.
    {
      uint64_t bloom_offset = 0;
      std::memcpy(&bloom_offset, good.data() + good.size() - 12, 8);
      std::string no_bloom = good.substr(0, bloom_offset);
      const uint64_t bits = 0;
      const int32_t hashes = 7;
      const uint32_t len = 0;
      no_bloom.append(reinterpret_cast<const char*>(&bits), 8);
      no_bloom.append(reinterpret_cast<const char*>(&hashes), 4);
      no_bloom.append(reinterpret_cast<const char*>(&len), 4);
      no_bloom.append(good.substr(good.size() - 20));
      write(no_bloom);
      SSTable sst(kSSTablePath);
      REQUIRE(!sst.ok());
      REQUIRE(sst.Get("k120", &v) == SSTableGetResult::kNotPresent);
    }
    // A record whose value length runs past the data section: the scan
    // stops there instead of allocating it.
    {
      std::string long_value = good;
      const uint32_t huge = 0x7fffffff;
      std::memcpy(&long_value[4], &huge, 4);  // first record's val_len
      write(long_value);
      SSTable sst(kSSTablePath);
      REQUIRE(sst.ok());  // footer, index and bloom are intact
      REQUIRE(sst.AllEntries().empty());
      REQUIRE(sst.Get("k100", &v) == SSTableGetResult::kNotPresent);
    }
    // The same with a length that runs past the data section but not past
    // the file: unchecked, the read succeeds and returns a garbage record
    // made of index and bloom bytes (found when the mutation
    // sstable-record-length-unchecked survived the case above).
    {
      uint64_t index_offset = 0;
      std::memcpy(&index_offset, good.data() + good.size() - 20, 8);
      std::string overrun = good;
      const uint32_t val_len = static_cast<uint32_t>(index_offset);
      std::memcpy(&overrun[4], &val_len, 4);
      write(overrun);
      SSTable sst(kSSTablePath);
      REQUIRE(sst.ok());
      REQUIRE(sst.AllEntries().empty());
      REQUIRE(sst.Get("k100", &v) == SSTableGetResult::kNotPresent);
    }
#undef REQUIRE
    std::remove(kSSTablePath);
  }

  std::cout << "All SSTable tests passed.\n";
  return 0;
}