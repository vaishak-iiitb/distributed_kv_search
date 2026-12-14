#include "storage/wal.h"

#include <fcntl.h>
#include <unistd.h>

#include <cstdio>
#include <cstring>

#include "storage/file_sync.h"

namespace {

// Small, dependency-free checksum (Fowler-Noll-Vo, 32-bit). Not
// cryptographically strong — doesn't need to be. It only needs to catch
// accidental corruption from a partial/torn write, not adversarial
// tampering.
uint32_t Fnv1a(const void* data, size_t len, uint32_t hash = 2166136261u) {
  const unsigned char* bytes = static_cast<const unsigned char*>(data);
  for (size_t i = 0; i < len; i++) {
    hash ^= bytes[i];
    hash *= 16777619u;
  }
  return hash;
}

template <typename T>
void WriteRaw(std::fstream& out, const T& value) {
  out.write(reinterpret_cast<const char*>(&value), sizeof(T));
}

template <typename T>
bool ReadRaw(std::fstream& in, T* value) {
  in.read(reinterpret_cast<char*>(value), sizeof(T));
  return static_cast<bool>(in);
}

}  // namespace

Wal::Wal(const std::string& path, WalSync sync) : path_(path), sync_(sync) {
  const bool existed = ::access(path_.c_str(), F_OK) == 0;
  // Open for append + read, create if missing. Binary mode: no newline
  // translation, which would corrupt the raw byte payloads.
  file_.open(path_,
              std::ios::in | std::ios::out | std::ios::binary | std::ios::app);
  if (!file_.is_open()) {
    // Create it fresh if it didn't exist, then reopen in read/write mode.
    std::fstream create(path_, std::ios::out | std::ios::binary);
    create.close();
    file_.open(path_, std::ios::in | std::ios::out | std::ios::binary);
  }
  if (sync_ == WalSync::kEveryWrite) {
    // fsync works on the file, not the descriptor: one on a separate
    // read-only fd covers what the fstream wrote.
    sync_fd_ = ::open(path_.c_str(), O_RDONLY | O_CLOEXEC);
    // A new WAL file must be in its directory before its records count.
    if (!existed) filesync::SyncDir(filesync::ParentDir(path_));
  }
}

Wal::~Wal() {
  if (file_.is_open()) {
    file_.close();
  }
  if (sync_fd_ >= 0) ::close(sync_fd_);
}

uint32_t Wal::Checksum(const std::string& key, const std::string& value,
                        OpType op_type) {
  uint32_t h = Fnv1a(key.data(), key.size());
  h = Fnv1a(value.data(), value.size(), h);
  uint8_t op_byte = static_cast<uint8_t>(op_type);
  h = Fnv1a(&op_byte, sizeof(op_byte), h);
  return h;
}

bool Wal::Append(const std::string& key, const std::string& value,
                  OpType op_type) {
  if (cut_failed_) return false;  // see Replay (Bug L)
  // Always append at the end, even though the stream is also open for
  // reading (Replay seeks independently).
  file_.clear();
  file_.seekp(0, std::ios::end);

  uint32_t checksum = Checksum(key, value, op_type);
  uint32_t key_len = static_cast<uint32_t>(key.size());
  uint32_t val_len = static_cast<uint32_t>(value.size());
  uint8_t op_byte = static_cast<uint8_t>(op_type);

  WriteRaw(file_, checksum);
  WriteRaw(file_, key_len);
  WriteRaw(file_, val_len);
  file_.write(key.data(), static_cast<std::streamsize>(key.size()));
  file_.write(value.data(), static_cast<std::streamsize>(value.size()));
  WriteRaw(file_, op_byte);

  file_.flush();
  if (!file_) {
    return false;
  }
  if (sync_ == WalSync::kEveryWrite && !filesync::SyncFd(sync_fd_)) {
    return false;  // not durable: the caller must not acknowledge it
  }

  // With WalSync::kNone the record is now in the OS page cache: it survives
  // a crash of this process, but not a power loss or kernel crash.
  //
  // There used to be a std::fflush(nullptr) here, described as the
  // durability point. It was not: this WAL writes through an fstream, and
  // fflush(nullptr) flushes only C stdio FILEs. It did lock every FILE in
  // the process, and on macOS that deadlocks against other threads that
  // fopen/fwrite/fclose (raft persistence of another node in the same
  // process). test_wal_stdio reproduces the hang.
  return true;
}

size_t Wal::Replay(const std::function<void(const WalRecord&)>& callback) {
  file_.clear();
  file_.seekg(0, std::ios::end);
  const long long file_size = static_cast<long long>(file_.tellg());
  file_.seekg(0, std::ios::beg);
  if (file_size < 0) return 0;

  size_t count = 0;
  long long valid = 0;  // bytes up to the end of the last good record
  while (true) {
    uint32_t stored_checksum = 0, key_len = 0, val_len = 0;

    if (!ReadRaw(file_, &stored_checksum)) break;  // clean EOF or short read
    if (!ReadRaw(file_, &key_len)) break;
    if (!ReadRaw(file_, &val_len)) break;

    // Phase 5 (M6, found by fuzz_wal_recover): a torn or corrupt header's
    // lengths are garbage. Check them against the bytes left in the file
    // before allocating (key + value + the op byte).
    const long long at = static_cast<long long>(file_.tellg());
    if (at < 0 || static_cast<long long>(key_len) + val_len + 1 > file_size - at) break;

    std::string key(key_len, '\0');
    if (key_len > 0) {
      file_.read(&key[0], key_len);
      if (!file_) break;  // torn write: header present, payload missing
    }

    std::string value(val_len, '\0');
    if (val_len > 0) {
      file_.read(&value[0], val_len);
      if (!file_) break;
    }

    uint8_t op_byte = 0;
    if (!ReadRaw(file_, &op_byte)) break;
    OpType op_type = static_cast<OpType>(op_byte);

    uint32_t computed_checksum = Checksum(key, value, op_type);
    if (computed_checksum != stored_checksum) {
      // Corrupt record — this is the crash-mid-write case. Stop here;
      // everything replayed so far is still valid and already delivered.
      break;
    }

    callback(WalRecord{key, value, op_type});
    count++;
    valid = static_cast<long long>(file_.tellg());
  }

  // Bug L (Phase 5, M6, found by fuzz_wal_recover). The engine keeps
  // appending to the WAL it recovered from. Records appended after a torn
  // tail sit behind bytes that Replay stops at, so the next recovery never
  // reached them: writes acknowledged after a crash were lost at the next
  // restart (with WalSync::kEveryWrite, the standalone server's only copy).
  // Cut the tail before anything is appended, as the Raft log does (Bug I).
  if (file_size > valid) {
    file_.close();
    bool ok = ::truncate(path_.c_str(), static_cast<off_t>(valid)) == 0;
    if (ok && sync_ == WalSync::kEveryWrite) ok = filesync::SyncFd(sync_fd_);
    file_.open(path_, std::ios::in | std::ios::out | std::ios::binary | std::ios::app);
    if (!ok || !file_.is_open()) {
      // Appending now would put records where no recovery reads them.
      cut_failed_ = true;
      std::fprintf(stderr, "wal %s: could not cut a torn tail; refusing appends\n",
                   path_.c_str());
    } else {
      std::fprintf(stderr, "wal %s: cut a torn tail of %lld byte(s) after replay\n",
                   path_.c_str(), file_size - valid);
    }
  }
  file_.clear();
  return count;
}

void Wal::Remove() {
  if (file_.is_open()) {
    file_.close();
  }
  if (sync_fd_ >= 0) {
    ::close(sync_fd_);
    sync_fd_ = -1;
  }
  std::remove(path_.c_str());
}