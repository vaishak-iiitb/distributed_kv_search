#!/bin/sh
# Phase 5 (M4): correlated power loss of a 3-node Raft group, on LazyFS.
#
#   test/crash/power_loss.sh <trials> [mode]
#
# Runs inside docker/lazyfs.Dockerfile (needs --privileged and /dev/fuse):
#   docker run --rm --privileged --device /dev/fuse -v "$PWD":/src:ro kvlazyfs \
#       /src/test/crash/power_loss.sh 50
#
# mode: "safe" (default), or "unsafe" = KV_UNSAFE_NO_FSYNC=1 on the servers,
# which must LOSE acknowledged writes (the sensitivity check: it shows the
# test can see a lost write at all). "single": the same, for the standalone
# kv_server (one process, no Raft), whose WAL is the only copy of a write.
#
# Each trial:
#   1. Start 3 kv_metadata_server processes (one Raft group with a client
#      port each); every node's data dir is on the one LazyFS mount.
#   2. Two clients PUT as fast as they can and record each write answered
#      OK (on the container's own disk, fsync'd).
#   3. After 3 s, SIGKILL all three servers at once, while writes are in
#      flight, then "lazyfs::clear-cache": every byte not fsync'd is gone,
#      on all three nodes at the same moment (a power loss of the rack).
#   4. Restart the three servers and read back every acknowledged write
#      from the leader. A trial passes only if none is missing.
#
# Prints one line per trial and a summary; exit 0 only if every trial passed.
# Exit 2: setup failed (build, mount, servers not starting).
set -u
TRIALS=${1:-50}
MODE=${2:-safe}
SRC=${SRC:-/src}
W=/w
LFS=/lfs
FIFO=$LFS/faults.fifo

say() { echo "power_loss: $*"; }

# --- build the servers (a Linux build of the read-only source) ---
rm -rf $W && cp -r "$SRC" $W && rm -rf $W/build $W/build-* || exit 2
cmake -S $W -B $W/build -DCMAKE_BUILD_TYPE=Release >/dev/null || exit 2
if [ "$MODE" = single ]; then
    cmake --build $W/build -j"$(nproc)" --target kv_server >/dev/null || exit 2
    BIN=$W/build/kv_server
    NSERVERS=1
else
    cmake --build $W/build -j"$(nproc)" --target kv_metadata_server >/dev/null || exit 2
    BIN=$W/build/kv_metadata_server
    NSERVERS=3
fi

# --- mount LazyFS ---
mkdir -p $LFS/root $LFS/mnt
sed "s#^fifo_path=.*#fifo_path=\"$FIFO\"#" /opt/lazyfs/lazyfs/config/default.toml > $LFS/config.toml
grep -q "fifo_path=\"$FIFO\"" $LFS/config.toml || { say "could not set fifo_path in the LazyFS config"; exit 2; }
(cd /opt/lazyfs/lazyfs && ./scripts/mount-lazyfs.sh -c $LFS/config.toml -m $LFS/mnt -r $LFS/root) >$LFS/mount.log 2>&1
for _ in $(seq 50); do mountpoint -q $LFS/mnt && [ -p $FIFO ] && break; sleep 0.1; done
mountpoint -q $LFS/mnt || { say "LazyFS did not mount"; cat $LFS/mount.log; exit 2; }
say "LazyFS $(cat /opt/lazyfs/COMMIT) mounted at $LFS/mnt; mode=$MODE"

CLUSTER="0=127.0.0.1:31000/127.0.0.1:31010,1=127.0.0.1:31001/127.0.0.1:31011,2=127.0.0.1:31002/127.0.0.1:31012"
ADDRS="127.0.0.1:31010 127.0.0.1:31011 127.0.0.1:31012"
ENVS=""
[ "$MODE" = unsafe ] && ENVS="KV_UNSAFE_NO_FSYNC=1"
if [ "$MODE" = single ]; then
    ADDRS="127.0.0.1:31020"
    export PL_PROTOCOL=single
fi

start_servers() {
    if [ "$MODE" = single ]; then
        $BIN 31020 $LFS/mnt/n0 >>$LFS/server-0.log 2>&1 &
        return
    fi
    for id in 0 1 2; do
        env $ENVS $BIN --id $id --cluster "$CLUSTER" --data-dir $LFS/mnt/n$id \
            >>$LFS/server-$id.log 2>&1 &
    done
}
# Match the full command line: on Linux, -x matches only the first 15
# characters of a process name, and kv_metadata_server is longer.
kill_servers() {
    pkill -9 -f "$BIN" 2>/dev/null
    for _ in $(seq 100); do pgrep -f "$BIN" >/dev/null || return 0; sleep 0.05; done
    say "servers survived SIGKILL"; exit 2
}
servers_up() { [ "$(pgrep -f "$BIN" | wc -l)" -eq "$NSERVERS" ]; }

passed=0
failed=0
t=1
while [ $t -le "$TRIALS" ]; do
    kill_servers
    rm -rf $LFS/mnt/n0 $LFS/mnt/n1 $LFS/mnt/n2 /tmp/acked
    echo "lazyfs::clear-cache" > $FIFO  # start each trial from a clean cache
    : > /tmp/acked
    start_servers
    sleep 0.3
    servers_up || { say "trial $t: servers did not start"; tail -5 $LFS/server-*.log; exit 2; }
    python3 "$SRC/test/crash/power_loss_client.py" write /tmp/acked 5 $((t * 10 + 1)) $ADDRS >/tmp/c1.out 2>&1 &
    c1=$!
    python3 "$SRC/test/crash/power_loss_client.py" write /tmp/acked.2 5 $((t * 10 + 2)) $ADDRS >/tmp/c2.out 2>&1 &
    c2=$!
    sleep 3
    kill_servers                               # all three at once, writes in flight
    echo "lazyfs::clear-cache" > $FIFO         # drop everything not fsync'd
    wait $c1 $c2
    cat /tmp/acked.2 >> /tmp/acked 2>/dev/null; rm -f /tmp/acked.2
    start_servers
    sleep 0.3
    # A node that cannot start from what survived the power loss is a
    # failed trial, not a setup problem.
    if servers_up; then
        result=$(python3 "$SRC/test/crash/power_loss_client.py" check /tmp/acked $ADDRS 2>&1)
        rc=$?
    else
        result="a server did not restart: $(tail -3 $LFS/server-*.log | tr '\n' ' ')"
        rc=1
    fi
    if [ $rc -eq 0 ] && [ "$(wc -l < /tmp/acked)" -gt 0 ]; then
        passed=$((passed + 1)); verdict=PASS
    else
        failed=$((failed + 1)); verdict=FAIL
    fi
    say "trial $t: $verdict; $(echo "$result" | head -1)"
    [ "$verdict" = FAIL ] && echo "$result" | sed -n '2,4p'
    t=$((t + 1))
done
kill_servers
(cd /opt/lazyfs/lazyfs && ./scripts/umount-lazyfs.sh -m $LFS/mnt) >/dev/null 2>&1 || fusermount -uz $LFS/mnt
say "mode=$MODE: $passed of $TRIALS trials lost no acknowledged write"
[ $failed -eq 0 ]
