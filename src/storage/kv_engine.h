#pragma once

#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "storage/memtable.h"
#include "storage/wal.h"

// Composes Memtable + a list of immutable SSTables + Compactor into one
// coherent, crash-recoverable key-value engine. See sections 1-3 of the
// accompanying doc for the read-order and recovery invariants this class
// is responsible for maintaining.
class KVEngine {
 public:
  // `data_dir`: where WAL and SSTable files live. Created if it doesn't
  // exist; scanned for pre-existing files (crash recovery) if it does.
  //
  // `wal_sync` (Phase 5, M4): kEveryWrite makes every acknowledged Put and
  // Delete survive a power loss: the WAL is fsync'd per write, and a
  // flushed or compacted SSTable is fsync'd (file and directory) before the
  // WAL or the tables it replaces are deleted. kNone is for an engine under
  // Raft, whose log is the durable copy (docs/phase5/durability.md).
  explicit KVEngine(const std::string& data_dir,
                     size_t memtable_threshold_bytes = 4 * 1024 * 1024,
                     size_t compaction_threshold_files = 4,
                     WalSync wal_sync = WalSync::kNone);

  KVEngine(const KVEngine&) = delete;
  KVEngine& operator=(const KVEngine&) = delete;

  // Returns false only on an underlying WAL write failure — caller must
  // not acknowledge the client in that case.
  bool Put(const std::string& key, const std::string& value);
  bool Delete(const std::string& key);

  // Returns true and sets *out_value if found; false if not present or
  // deleted (indistinguishable to the caller — a tombstone means "not
  // found" from here on).
  bool Get(const std::string& key, std::string* out_value);

  // Phase 5 (M5). A consistent copy of the engine's current contents in
  // `dir` (created; must not exist yet): flushes the memtable to an
  // SSTable, then hard-links every live SSTable into `dir`. SSTables are
  // immutable, and a link keeps a file alive after compaction deletes the
  // original, so this costs O(number of files), not O(data). Appends the
  // linked file names to `*files`, oldest first (the order the engine reads
  // them in). With `sync`, each file and `dir` are made durable. Returns
  // false on any failure; `dir` may then hold some of the files.
  bool Checkpoint(const std::string& dir, bool sync, std::vector<std::string>* files);

 private:
  bool FlushLocked();   // caller must hold mutex_; false if the flush failed
  void MaybeFlush();    // caller must hold mutex_
  void MaybeCompact();  // caller must hold mutex_

  std::string data_dir_;
  size_t memtable_threshold_bytes_;
  size_t compaction_threshold_files_;
  WalSync wal_sync_;

  std::mutex mutex_;
  std::unique_ptr<Memtable> memtable_;
  std::vector<std::string> sstable_paths_;  // oldest first, newest at back

  int next_sstable_id_;
  int next_wal_id_;
};