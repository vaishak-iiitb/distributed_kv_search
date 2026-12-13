#pragma once

// Phase 5 (M4): the one place that decides what "make this durable" means.
//
// - macOS: plain fsync() hands the data to the drive but does not ask the
//   drive to flush its own write cache, so a power loss can still lose
//   it. F_FULLFSYNC does ask. It is much slower, which is why group commit
//   (M3b) and batching (M3c) matter more with it.
// - Everywhere: a new or renamed file is durable only once its directory
//   is, so creating or renaming a file needs a sync of the directory too.
//
// Callers keep their own policy knobs (KV_UNSAFE_NO_FSYNC and the test-only
// delay live in raft/persistence.cpp); this layer only does the sync.

#include <atomic>
#include <cstdint>
#include <string>

namespace filesync {

// Makes the file behind `fd` durable. On macOS uses F_FULLFSYNC, falling
// back to fsync() where the file system does not support it, or always
// fsync() when KV_FSYNC_MODE=plain (benchmark knob, announced on stderr).
// Elsewhere fsync(). Returns false if the sync failed.
bool SyncFd(int fd);

// Opens `path` and syncs it (data written through another handle, e.g. an
// ofstream that has been flushed or closed, included).
bool SyncFile(const std::string& path);

// Syncs the directory `dir`, making creations, renames and removals of its
// entries durable.
bool SyncDir(const std::string& dir);

// The directory part of a file path ("." for a bare name).
std::string ParentDir(const std::string& path);

// Counts, for tests and STATS-style reporting. Process-wide.
struct Counts {
    std::atomic<std::uint64_t> full_fsyncs{0};   // F_FULLFSYNC succeeded
    std::atomic<std::uint64_t> plain_fsyncs{0};  // fsync() used (not macOS, fallback or plain mode)
    std::atomic<std::uint64_t> dir_syncs{0};     // SyncDir; also counted in one of the two above
};
Counts& counts();

}  // namespace filesync
