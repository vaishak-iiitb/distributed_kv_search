# Linux build/test environment matching the CI runners (ubuntu-24.04).
#   docker build -t kvdev -f docker/dev.Dockerfile docker
#   docker run --rm --cpus=2 -v "$PWD":/src:ro kvdev sh -c 'cp -r /src /w && cd /w && ...'
FROM ubuntu:24.04
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      g++ clang cmake make python3 iproute2 procps ca-certificates \
    && rm -rf /var/lib/apt/lists/*
