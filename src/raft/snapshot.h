#pragma once

// Phase 5 (M5): Raft snapshots of the KV state machine.
//
// A snapshot is a directory <root>/snap-<last_included_index, 20 digits>
// holding hard links to the KV engine's SSTables (KVEngine::Checkpoint)
// and a MANIFEST. It is valid only once the MANIFEST exists: it is written
// to a temp file, synced, renamed into place and the directory synced, and
// the whole snapshot is built in a temp directory that is renamed into
// place last. A crash at any point leaves either the previous snapshots
// only, or the new one complete.
//
// MANIFEST (text):
//   KVSNAP 1
//   last_included_index <i>
//   last_included_term <t>
//   dedup <n>            then n lines "<client_id> <sequence_num>"
//   files <n>            then n lines "<name> <size>", oldest first
//   crc <crc32 of every byte before this line>
//
// Files carry sizes, not checksums: a checksum would read all the data
// while the node is locked, and the checkpoint is meant to cost
// O(number of files). The files were synced before the MANIFEST was
// written, so a crash cannot leave them short; LoadLatest checks sizes.

#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "raft/command.h"
#include "raft/rpc.h"

namespace raft {

struct SnapshotFile {
    std::string name;
    std::uint64_t size = 0;
};

struct SnapshotMeta {
    LogIndex last_included_index = 0;
    Term last_included_term = 0;
    // The apply-time dedup table at last_included_index.
    std::map<ClientId, SequenceNum> dedup;
    std::vector<SnapshotFile> files;  // SSTables, oldest first
};

std::uint32_t Crc32(const void* data, std::size_t size, std::uint32_t crc = 0);

std::string EncodeManifest(const SnapshotMeta& meta);
std::optional<SnapshotMeta> DecodeManifest(const std::string& text);

struct LoadedSnapshot {
    std::string dir;
    SnapshotMeta meta;
};

class SnapshotStore {
public:
    // `root` is created on first use. `sync` false skips every fsync
    // (KV_UNSAFE_NO_FSYNC, benchmark ablation only).
    SnapshotStore(std::string root, bool sync);

    const std::string& root() const { return root_; }

    // Builds a snapshot. `fill(dir, &names)` puts the SSTables into the
    // fresh directory `dir` (durably, if this store syncs) and lists them
    // oldest first; then the MANIFEST is written with `meta` plus each file's
    // size, and the directory is renamed into place. False on any
    // failure (nothing new is then visible to LoadLatest).
    bool Create(SnapshotMeta meta,
                const std::function<bool(const std::string& dir, std::vector<std::string>* names)>& fill);

    // The newest snapshot whose MANIFEST reads back with a good CRC and whose
    // files all exist with the listed sizes.
    std::optional<LoadedSnapshot> LoadLatest() const;

    // Deletes all but the newest `keep` snapshots, and leftover temp dirs.
    void Prune(std::size_t keep) const;

    static std::string DirName(LogIndex index);

private:
    std::string root_;
    bool sync_;
};

}  // namespace raft
