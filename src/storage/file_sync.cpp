#include "storage/file_sync.h"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstdlib>

namespace filesync {
namespace {

#if defined(__APPLE__)
// Benchmark knob: KV_FSYNC_MODE=plain uses plain fsync() on macOS too, to
// measure what F_FULLFSYNC costs. A power loss can then lose data the drive
// had cached. Read once per process.
bool PlainMode() {
    static const bool plain = [] {
        const char* v = std::getenv("KV_FSYNC_MODE");
        const bool on = v != nullptr && std::string(v) == "plain";
        if (on) {
            std::fprintf(stderr,
                         "NOTE: KV_FSYNC_MODE=plain: fsync() without F_FULLFSYNC; the drive's "
                         "cache is not flushed (benchmark only).\n");
        }
        return on;
    }();
    return plain;
}
#endif

bool PlainFsync(int fd) {
    if (::fsync(fd) != 0) return false;
    counts().plain_fsyncs.fetch_add(1, std::memory_order_relaxed);
    return true;
}

}  // namespace

Counts& counts() {
    static Counts c;
    return c;
}

bool SyncFd(int fd) {
    if (fd < 0) return false;
#if defined(__APPLE__) && defined(F_FULLFSYNC)
    if (!PlainMode()) {
        if (::fcntl(fd, F_FULLFSYNC) == 0) {
            counts().full_fsyncs.fetch_add(1, std::memory_order_relaxed);
            return true;
        }
        // Some file systems (network, FUSE) do not implement it.
        if (errno != ENOTSUP && errno != ENOTTY && errno != EINVAL) return false;
    }
#endif
    return PlainFsync(fd);
}

bool SyncFile(const std::string& path) {
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) return false;
    const bool ok = SyncFd(fd);
    ::close(fd);
    return ok;
}

bool SyncDir(const std::string& dir) {
    const int fd = ::open(dir.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) return false;
    // The same sync as a file (F_FULLFSYNC on macOS where supported): the
    // directory entry has to leave the drive's cache too.
    const bool ok = SyncFd(fd);
    ::close(fd);
    if (ok) counts().dir_syncs.fetch_add(1, std::memory_order_relaxed);
    return ok;
}

std::string ParentDir(const std::string& path) {
    const auto slash = path.find_last_of('/');
    if (slash == std::string::npos) return ".";
    if (slash == 0) return "/";
    return path.substr(0, slash);
}

}  // namespace filesync
