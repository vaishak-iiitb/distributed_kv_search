# Local libFuzzer environment (Apple clang has no fuzzer runtime).
# Same compiler as the CI runner (ubuntu-24.04, clang 18).
#   docker build -t kv-fuzz fuzz
#   docker run --rm -v "$PWD":/src -w /src kv-fuzz scripts/fuzz_run.sh ...
FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends \
      clang-18 libclang-rt-18-dev llvm-18 cmake make python3 git ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s /usr/bin/clang++-18 /usr/local/bin/clang++ \
    && ln -s /usr/bin/clang-18 /usr/local/bin/clang \
    && ln -s /usr/bin/llvm-symbolizer-18 /usr/local/bin/llvm-symbolizer \
    && git config --system --add safe.directory /src
