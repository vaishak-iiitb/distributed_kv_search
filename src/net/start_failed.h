#pragma once

#include <cstdio>
#include <cstring>

namespace net {

// Prints why a server could not start listening. Start() itself only returns
// false; without this line a failure such as a port already in use (seen on
// Linux CI, docs/phase5/ci.md) leaves nothing to diagnose it with.
inline void StartFailed(const char* who, const char* step, int port, int err) {
    std::fprintf(stderr, "%s: %s on port %d failed: %s (errno %d)\n", who, step, port,
                 std::strerror(err), err);
}

}  // namespace net
