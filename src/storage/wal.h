#pragma once

#include <cstdint>
#include <fstream>
#include <functional>
#include <string>

enum class OpType : uint8_t {
  kPut = 0,
  kDelete = 1,
};

// Phase 5 (M4). kNone: a record is flushed to the OS, not fsync'd; it
// survives a crash of the process, not a power loss. Right under Raft,
// where the Raft log is fsync'd and applied again on restart. kEveryWrite:
// every Append is fsync'd (F_FULLFSYNC on macOS) before it returns; for the
// standalone server, where the WAL is the only copy.
enum class WalSync { kNone, kEveryWrite };

struct WalRecord {
  std::string key;
  std::string value;  // empty/unused for kDelete
  OpType op_type;
};

// Append-only log of writes. Every Put/Delete is written here before being
// acknowledged: flushed to the OS, and with WalSync::kEveryWrite also
// fsync'd (docs/phase5/durability.md).
class Wal {
 public:
  // Opens (or creates) the WAL file at `path` for appending.
  explicit Wal(const std::string& path, WalSync sync = WalSync::kNone);
  ~Wal();

  Wal(const Wal&) = delete;
  Wal& operator=(const Wal&) = delete;

  // Appends one record and flushes it to the OS (and fsyncs it with
  // WalSync::kEveryWrite). Returns false on any
  // I/O failure (caller must NOT acknowledge the client if this fails).
  bool Append(const std::string& key, const std::string& value,
              OpType op_type);

  // Replays every valid record from the start of the file, in order,
  // invoking `callback` for each. Stops at the first corrupt or
  // incomplete record (crash-mid-write case) without erroring out —
  // that's expected recovery behavior, not a failure. Then cuts the file
  // back to the end of the last valid record, so that records appended
  // afterwards follow it and are replayed next time (Bug L, Phase 5 M6).
  // Returns the number of valid records replayed.
  size_t Replay(const std::function<void(const WalRecord&)>& callback);

  // Deletes the underlying WAL file. Call this only after a memtable
  // flush derived from this WAL is durably on disk as an SSTable.
  void Remove();

 private:
  static uint32_t Checksum(const std::string& key, const std::string& value,
                            OpType op_type);

  std::string path_;
  std::fstream file_;
  WalSync sync_ = WalSync::kNone;
  int sync_fd_ = -1;  // kEveryWrite: a read-only fd on the same file, for fsync
  bool cut_failed_ = false;  // Replay could not cut a torn tail (Bug L)
};