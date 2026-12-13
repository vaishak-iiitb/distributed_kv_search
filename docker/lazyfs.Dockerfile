# Phase 5 (M4): crash-consistency tests on LazyFS.
#
# LazyFS (https://github.com/dsrhaslab/lazyfs) is a FUSE file system that
# keeps written data in its own cache until fsync, and drops everything not
# fsync'd when told to ("lazyfs::clear-cache"): a power loss, simulated.
#
#   docker build -t kvlazyfs -f docker/lazyfs.Dockerfile docker
#   docker run --rm --privileged --device /dev/fuse -v "$PWD":/src:ro kvlazyfs \
#       /src/test/crash/power_loss.sh 50
#
# Needs --privileged (or --cap-add SYS_ADMIN) and /dev/fuse for the mount.
FROM ubuntu:24.04
ARG LAZYFS_REF=main
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      g++ cmake make git ca-certificates python3 procps \
      libfuse3-dev libfuse3-3 fuse3 \
    && rm -rf /var/lib/apt/lists/*
RUN echo user_allow_other >> /etc/fuse.conf
RUN git clone https://github.com/dsrhaslab/lazyfs.git /opt/lazyfs \
    && cd /opt/lazyfs && git checkout "$LAZYFS_REF" && git rev-parse HEAD > /opt/lazyfs/COMMIT \
    && cd libs/libpcache && ./build.sh \
    && cd /opt/lazyfs/lazyfs && ./build.sh
