#pragma once

// Shared by the fuzz targets. A property failure aborts, which libFuzzer
// reports as a crash and saves the input.

#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <string>

#define FUZZ_CHECK(cond)                                                          \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "FUZZ_CHECK failed: %s at %s:%d\n", #cond,       \
                         __FILE__, __LINE__);                                     \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

namespace fuzz {

// A scratch file for targets that read files; one per process, reused.
inline std::string ScratchPath(const char* name) {
    const char* dir = std::getenv("TMPDIR");
    return std::string(dir && *dir ? dir : "/tmp") + "/kvfuzz-" + std::to_string(::getpid()) +
           "-" + name;
}

inline void WriteFile(const std::string& path, const std::string& bytes) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
}

inline std::string ReadFile(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
}

}  // namespace fuzz
