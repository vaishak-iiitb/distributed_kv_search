#include "raft/persistence.h"

#include "storage/file_sync.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <thread>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <fstream>
#include <sstream>

#if !defined(_WIN32)
#include <fcntl.h>
#include <unistd.h>
#endif

namespace raft {
namespace {

std::uint32_t Fnv1a(const void* data, std::size_t len, std::uint32_t seed) {
    const auto* bytes = static_cast<const unsigned char*>(data);
    std::uint32_t hash = seed;
    for (std::size_t i = 0; i < len; ++i) {
        hash ^= bytes[i];
        hash *= 16777619u;
    }
    return hash;
}

void WriteU32LE(std::ostream& out, std::uint32_t v) {
    for (int i = 0; i < 4; ++i) out.put(static_cast<char>((v >> (8 * i)) & 0xFF));
}
void WriteU64LE(std::ostream& out, std::uint64_t v) {
    for (int i = 0; i < 8; ++i) out.put(static_cast<char>((v >> (8 * i)) & 0xFF));
}
bool ReadU32LE(std::istream& in, std::uint32_t& out) {
    std::uint32_t v = 0;
    for (int i = 0; i < 4; ++i) {
        const int c = in.get();
        if (c == EOF) return false;
        v |= static_cast<std::uint32_t>(static_cast<unsigned char>(c)) << (8 * i);
    }
    out = v;
    return true;
}
bool ReadU64LE(std::istream& in, std::uint64_t& out) {
    std::uint64_t v = 0;
    for (int i = 0; i < 8; ++i) {
        const int c = in.get();
        if (c == EOF) return false;
        v |= static_cast<std::uint64_t>(static_cast<unsigned char>(c)) << (8 * i);
    }
    out = v;
    return true;
}

// Benchmark ablation ONLY (docs/benchmarks.md, "fsync off"). With
// KV_UNSAFE_NO_FSYNC=1 in the environment, Raft persistence skips fsync and
// a crash or power loss can lose acknowledged writes and votes, which breaks
// Raft's safety. Read once per process; announced on stderr so a run with it
// can't pass unnoticed. Never set it outside a benchmark.
bool UnsafeNoFsync() {
    static const bool unsafe = [] {
        const char* v = std::getenv("KV_UNSAFE_NO_FSYNC");
        const bool on = v != nullptr && std::string(v) == "1";
        if (on) {
            std::fprintf(stderr,
                         "WARNING: KV_UNSAFE_NO_FSYNC=1: Raft state and log are NOT fsync'd. "
                         "Benchmark ablation only; acknowledged writes can be lost.\n");
        }
        return on;
    }();
    return unsafe;
}

// TEST ONLY (Phase 5, M3b). KV_TEST_FSYNC_DELAY_US=<n> sleeps n microseconds
// before every Raft fsync, to model a slow disk (a laptop SSD with
// F_FULLFSYNC, or a network disk, takes milliseconds per fsync). Group commit
// only pays off when fsyncs are slow enough to overlap, and this machine's
// plain fsync is not; group_commit_test uses the knob to test coalescing
// deterministically. Read once per process.
void SlowFsyncForTest() {
    static const long delay_us = [] {
        const char* v = std::getenv("KV_TEST_FSYNC_DELAY_US");
        return v != nullptr ? std::strtol(v, nullptr, 10) : 0L;
    }();
    if (delay_us > 0) std::this_thread::sleep_for(std::chrono::microseconds(delay_us));
}

bool FsyncPath(const std::string& path) {
#if defined(_WIN32)
    (void)path;
    return true;
#else
    if (UnsafeNoFsync()) return true;
    SlowFsyncForTest();
    return filesync::SyncFile(path);  // M4: F_FULLFSYNC on macOS
#endif
}

// Phase 5 (M4): a created or renamed file is durable only once its
// directory is. Skipped under KV_UNSAFE_NO_FSYNC like every other sync.
bool SyncParentDir(const std::string& path) {
    if (UnsafeNoFsync()) return true;
    return filesync::SyncDir(filesync::ParentDir(path));
}

}  // namespace

bool RaftFsyncEnabled() { return !UnsafeNoFsync(); }

TermVoteStore::TermVoteStore(std::string path) : path_(std::move(path)) {}

bool TermVoteStore::Save(const PersistedTermVote& state) {
    const std::string tmp_path = path_ + ".tmp";
    {
        std::ofstream out(tmp_path, std::ios::binary | std::ios::trunc);
        if (!out) return false;
        WriteU64LE(out, state.current_term);
        out.put(state.voted_for.has_value() ? 1 : 0);
        WriteU32LE(out, state.voted_for.value_or(0));
        out.flush();
        if (!out) return false;
    }
    if (!FsyncPath(tmp_path)) return false;
    if (counters_ != nullptr) NodeCounters::Add(counters_->fsyncs);
    if (std::rename(tmp_path.c_str(), path_.c_str()) != 0) return false;
    return SyncParentDir(path_);  // M4: the rename itself must survive a power loss
}

std::optional<PersistedTermVote> TermVoteStore::Load() const {
    std::ifstream in(path_, std::ios::binary);
    if (!in) return std::nullopt;

    PersistedTermVote state;
    std::uint64_t term = 0;
    if (!ReadU64LE(in, term)) return std::nullopt;
    state.current_term = term;

    const int has_vote = in.get();
    if (has_vote == EOF) return std::nullopt;

    std::uint32_t voted_for = 0;
    if (!ReadU32LE(in, voted_for)) return std::nullopt;

    if (has_vote == 1) state.voted_for = voted_for;
    return state;
}

PersistedLogStore::PersistedLogStore(std::string path) : path_(std::move(path)) {}

PersistedLogStore::~PersistedLogStore() {
    if (fd_ >= 0) ::close(fd_);
}

bool PersistedLogStore::OpenLocked() {
    if (fd_ >= 0) return true;
    const bool existed = ::access(path_.c_str(), F_OK) == 0;
    fd_ = ::open(path_.c_str(), O_WRONLY | O_APPEND | O_CREAT | O_CLOEXEC, 0644);
    if (fd_ < 0) return false;
    // M4: a log file this call created exists after a power loss only once
    // its directory entry is durable; until then every record in it is at risk.
    if (!existed && !SyncParentDir(path_)) {
        ::close(fd_);
        fd_ = -1;
        return false;
    }
    // Bug I: drop a torn tail before the first append after a replay.
    if (valid_bytes_ >= 0) {
        const off_t size = ::lseek(fd_, 0, SEEK_END);
        if (size > static_cast<off_t>(valid_bytes_)) {
            if (::ftruncate(fd_, static_cast<off_t>(valid_bytes_)) != 0 ||
                (!UnsafeNoFsync() && !filesync::SyncFd(fd_))) {
                ::close(fd_);
                fd_ = -1;
                return false;
            }
            std::fprintf(stderr, "raft log %s: cut a torn tail of %lld byte(s) after replay\n",
                         path_.c_str(), static_cast<long long>(size) - valid_bytes_);
        }
        valid_bytes_ = -1;
    }
    return true;
}

std::uint32_t PersistedLogStore::Checksum(Term term, const std::string& command) {
    std::uint32_t h = Fnv1a(&term, sizeof(term), 2166136261u);
    h = Fnv1a(command.data(), command.size(), h);
    return h;
}

bool PersistedLogStore::Append(Term term, const std::string& command) {
    return AppendBatch({LogEntry{term, command}}, /*sync=*/true);
}

bool PersistedLogStore::AppendBatch(const std::vector<LogEntry>& entries, bool sync) {
    if (entries.empty() && !sync) return true;
    std::ostringstream buf;
    for (const LogEntry& e : entries) {
        WriteU32LE(buf, Checksum(e.term, e.command));
        WriteU64LE(buf, e.term);
        WriteU32LE(buf, static_cast<std::uint32_t>(e.command.size()));
        buf.write(e.command.data(), static_cast<std::streamsize>(e.command.size()));
    }
    const std::string bytes = buf.str();

    std::lock_guard<std::mutex> lock(file_mutex_);
    if (!OpenLocked()) return false;
    std::size_t done = 0;
    while (done < bytes.size()) {
        const ssize_t n = ::write(fd_, bytes.data() + done, bytes.size() - done);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        done += static_cast<std::size_t>(n);
    }
    // written_ only after the bytes are in the file, so a concurrent
    // SyncAppended never claims durability for records it has not covered.
    written_ += entries.size();
    if (counters_ != nullptr && !entries.empty()) {
        NodeCounters::Add(counters_->log_records_written, entries.size());
        NodeCounters::Add(counters_->log_writes);
    }
    if (sync) {
        if (!UnsafeNoFsync()) SlowFsyncForTest();
        if (!UnsafeNoFsync() && !filesync::SyncFd(fd_)) return false;
        CountFsync();
        durable_ = written_.load();  // fsync covers every earlier write too
    }
    return true;
}

bool PersistedLogStore::SyncAppended() {
    std::unique_lock<std::mutex> lock(file_mutex_);
    const std::uint64_t target = written_.load();
    const std::uint64_t generation = generation_;
    for (;;) {
        // After a Rewrite the file our records were in is gone; Rewrite
        // itself made the new file durable and set durable_.
        if (generation_ != generation) return true;
        if (durable_.load() >= target) return true;  // an earlier fsync covered us
        if (!sync_in_progress_) break;
        sync_done_.wait(lock);  // that fsync may cover us; look again when it ends
    }
    sync_in_progress_ = true;
    // Cover everything written so far, not only our own records: the
    // callers waiting above are released by this one fsync.
    const std::uint64_t covering = written_.load();
    // A duplicate shares the open file, so fsync on it syncs the same file;
    // and Rewrite may close fd_ while we are in fsync below.
    const int fd = fd_ < 0 ? -1 : ::dup(fd_);
    bool ok = false;
    if (fd >= 0) {
        // The fsync runs without file_mutex_: appends continue meanwhile and
        // are covered by the NEXT sync, not this one.
        lock.unlock();
        if (!UnsafeNoFsync()) SlowFsyncForTest();
        ok = UnsafeNoFsync() || filesync::SyncFd(fd);
        ::close(fd);
        lock.lock();
        if (ok) {
            CountFsync();
            if (generation == generation_ && covering > durable_.load()) durable_ = covering;
        }
    }
    sync_in_progress_ = false;
    sync_done_.notify_all();  // a failed fsync: each waiter tries its own
    return ok;
}

void PersistedLogStore::CountFsync() const {
    if (counters_ != nullptr) NodeCounters::Add(counters_->fsyncs);
}

namespace {

// Phase 5 (M5). A log that starts after a snapshot begins with one header
// record: term kBaseRecordTerm (no real entry has that term) and command
// "BASE <index> <term>", with the usual checksum. A file without it starts
// at index 1, so logs written before M5 read as they did.
constexpr std::uint64_t kBaseRecordTerm = ~std::uint64_t{0};

std::string BaseRecordCommand(LogIndex index, Term term) {
    return "BASE " + std::to_string(index) + " " + std::to_string(term);
}

bool ParseBaseRecord(const std::string& command, LogIndex* index, Term* term) {
    unsigned long long i = 0, t = 0;
    char tail = 0;
    if (std::sscanf(command.c_str(), "BASE %llu %llu%c", &i, &t, &tail) != 2) return false;
    *index = static_cast<LogIndex>(i);
    *term = static_cast<Term>(t);
    return true;
}

}  // namespace

bool PersistedLogStore::Rewrite(const Log& log) {
    const std::string tmp_path = path_ + ".tmp";
    {
        std::ofstream out(tmp_path, std::ios::binary | std::ios::trunc);
        if (!out) return false;
        if (log.base_index() > 0) {
            const std::string base = BaseRecordCommand(log.base_index(), log.base_term());
            WriteU32LE(out, Checksum(kBaseRecordTerm, base));
            WriteU64LE(out, kBaseRecordTerm);
            WriteU32LE(out, static_cast<std::uint32_t>(base.size()));
            out.write(base.data(), static_cast<std::streamsize>(base.size()));
        }
        for (LogIndex i = log.base_index() + 1; i <= log.last_index(); ++i) {
            const auto entry = log.at(i);
            if (!entry) return false;  // shouldn't happen; log is self-consistent
            WriteU32LE(out, Checksum(entry->term, entry->command));
            WriteU64LE(out, entry->term);
            WriteU32LE(out, static_cast<std::uint32_t>(entry->command.size()));
            out.write(entry->command.data(),
                     static_cast<std::streamsize>(entry->command.size()));
        }
        out.flush();
        if (!out) return false;
    }
    if (!FsyncPath(tmp_path)) return false;
    CountFsync();
    std::lock_guard<std::mutex> lock(file_mutex_);
    if (fd_ >= 0) {
        ::close(fd_);  // it refers to the file about to be replaced
        fd_ = -1;
    }
    if (std::rename(tmp_path.c_str(), path_.c_str()) != 0) return false;
    ++generation_;
    valid_bytes_ = -1;  // the new file holds only whole records
    // M5: counts are records after the base. Moving the base invalidates the
    // old counts, so a failed directory sync below claims nothing durable.
    const bool same_base = base_index_.load() == log.base_index();
    const std::uint64_t old_durable = durable_.load();
    base_index_ = log.base_index();
    base_term_ = log.base_term();
    written_ = log.size();
    // M4: the renamed file is not durable until its directory entry is.
    if (!SyncParentDir(path_)) {
        // Never claim more than the new file holds.
        durable_ = same_base ? std::min<std::uint64_t>(old_durable, log.size()) : 0;
        return false;
    }
    durable_ = log.size();
    return true;
}

std::size_t PersistedLogStore::Replay(
    const std::function<void(Term, const std::string&)>& callback) const {
    base_index_ = 0;
    base_term_ = 0;
    std::ifstream in(path_, std::ios::binary);
    if (!in) return 0;
    // Bug J (Phase 5, M6, found by fuzz_log_replay): a torn or corrupt
    // record's length field is garbage. Check it against the bytes left in
    // the file BEFORE allocating, or a node asks for up to 4 GiB at restart.
    in.seekg(0, std::ios::end);
    const long long file_size = static_cast<long long>(in.tellg());
    in.seekg(0, std::ios::beg);
    if (file_size < 0) return 0;

    std::size_t count = 0;
    long long valid = 0;  // bytes up to the end of the last good record
    while (true) {
        std::uint32_t stored_checksum = 0;
        if (!ReadU32LE(in, stored_checksum)) break;

        std::uint64_t term = 0;
        if (!ReadU64LE(in, term)) break;

        std::uint32_t command_len = 0;
        if (!ReadU32LE(in, command_len)) break;

        const long long at = static_cast<long long>(in.tellg());
        if (at < 0 || static_cast<long long>(command_len) > file_size - at) break;
        std::string command(command_len, '\0');
        if (command_len > 0) {
            in.read(command.data(), static_cast<std::streamsize>(command_len));
            if (static_cast<std::uint32_t>(in.gcount()) != command_len) break;
        }

        if (Checksum(term, command) != stored_checksum) break;

        if (term == kBaseRecordTerm) {
            // M5: only the first record may be the base header.
            LogIndex index = 0;
            Term base_term = 0;
            if (count != 0 || valid != 0 || !ParseBaseRecord(command, &index, &base_term)) break;
            base_index_ = index;
            base_term_ = base_term;
            valid = static_cast<long long>(in.tellg());
            continue;
        }

        callback(term, command);
        ++count;
        valid = static_cast<long long>(in.tellg());
    }
    // Everything replayed was read back from the file, so it is on disk.
    // Anything after `valid` is a torn or corrupt tail: OpenLocked cuts it
    // off before the next append (Bug I).
    written_ = count;
    durable_ = count;
    valid_bytes_ = valid;
    return count;
}

}  // namespace raft