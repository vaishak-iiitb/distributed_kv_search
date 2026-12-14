// A main() for builds without libFuzzer: runs the target in the same
// executable on every file named on the command line, or in the
// directories named. A property failure aborts (non-zero exit), so ctest
// can run committed corpora and crash reproducers as regression tests.
#include <dirent.h>
#include <sys/stat.h>

#include <algorithm>
#include <cstdlib>
#include <new>
#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

#include "fuzz_util.h"

// libFuzzer reports a single huge allocation as a crash (-malloc_limit_mb);
// so does this driver, so that the reproducers of such bugs fail in plain
// builds too, where a 4 GiB allocation might otherwise just succeed.
// Sanitizer runtimes define operator new themselves (a second definition
// does not link), so under a sanitizer its own max_allocation_size_mb does
// the same job.
static constexpr std::size_t kAllocLimitMb = 256;

#if defined(__has_feature)
#if __has_feature(address_sanitizer) || __has_feature(thread_sanitizer)
#define KV_REPLAY_SANITIZER 1
#endif
#endif
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
#define KV_REPLAY_SANITIZER 1
#endif

#ifdef KV_REPLAY_SANITIZER
#define KV_ALLOC_OPTIONS "max_allocation_size_mb=256:allocator_may_return_null=0"
extern "C" const char* __asan_default_options() { return KV_ALLOC_OPTIONS; }
extern "C" const char* __tsan_default_options() { return KV_ALLOC_OPTIONS; }
#else
void* operator new(std::size_t n) {
    if (n > (kAllocLimitMb << 20)) {
        std::fprintf(stderr, "replay_main: allocation of %zu bytes is over the limit\n", n);
        std::abort();
    }
    if (void* p = std::malloc(n ? n : 1)) return p;
    throw std::bad_alloc();
}
void operator delete(void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }
#endif

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size);

static void Collect(const std::string& path, std::vector<std::string>* out) {
    struct stat st;
    if (::stat(path.c_str(), &st) != 0) return;  // a missing dir has no inputs
    if (!S_ISDIR(st.st_mode)) {
        out->push_back(path);
        return;
    }
    DIR* d = ::opendir(path.c_str());
    if (!d) return;
    while (dirent* e = ::readdir(d)) {
        const std::string name = e->d_name;
        if (name == "." || name == ".." || name[0] == '.') continue;
        Collect(path + "/" + name, out);
    }
    ::closedir(d);
}

int main(int argc, char** argv) {
    std::vector<std::string> files;
    for (int i = 1; i < argc; ++i) Collect(argv[i], &files);
    std::sort(files.begin(), files.end());
    for (const std::string& f : files) {
        const std::string bytes = fuzz::ReadFile(f);
        LLVMFuzzerTestOneInput(reinterpret_cast<const std::uint8_t*>(bytes.data()), bytes.size());
    }
    std::printf("%zu inputs ran\n", files.size());
    return files.empty() ? 1 : 0;
}
