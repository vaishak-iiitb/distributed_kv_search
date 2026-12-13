#!/usr/bin/env python3
"""Client side of test/crash/power_loss.sh.

    power_loss_client.py write  <acked-file> <seconds> <client_id> <host:port>...
    power_loss_client.py check  <acked-file> <host:port>...

PL_PROTOCOL=single: the standalone kv_server's protocol ("PUT key value",
no client id or sequence number) instead of the Raft ClientServer's.

write: PUTs keys p<client_id>-<n> as fast as it can for <seconds>, following
NOT_LEADER redirects, and appends "key value" to <acked-file> for every PUT
answered OK, flushing and fsyncing the file (on the container's own disk,
not LazyFS) before the next PUT. A PUT that times out or loses its
connection is not recorded: it may or may not have committed.

check: reads every recorded key from the leader (GET is served only by the
leader, after a ReadIndex round) and exits 1 if any acknowledged write is
missing or has another value. Prints how many were checked and lost.
"""
import os
import socket
import sys
import time


def ask(addr, line, timeout=2.0):
    host, port = addr.rsplit(":", 1)
    with socket.create_connection((host, int(port)), timeout=timeout) as s:
        s.sendall((line + "\n").encode())
        buf = b""
        while b"\n" not in buf:
            chunk = s.recv(4096)
            if not chunk:
                return None
            buf += chunk
        return buf.split(b"\n", 1)[0].decode().rstrip("\r")


def request(addrs, line, deadline):
    """Sends `line` to the leader. Returns the reply, or None if unsure."""
    target = addrs[0]
    while time.time() < deadline:
        try:
            reply = ask(target, line)
        except OSError:
            reply = None
        if reply is None or reply == "TIMEOUT":
            # Unknown outcome or no leader yet: try the next node.
            target = addrs[(addrs.index(target) + 1) % len(addrs)] if target in addrs else addrs[0]
            time.sleep(0.05)
            continue
        if reply.startswith("NOT_LEADER"):
            parts = reply.split()
            target = parts[1] if len(parts) > 1 else addrs[(addrs.index(target) + 1) % len(addrs)]
            time.sleep(0.01)
            continue
        return reply
    return None


def write(acked_path, seconds, client_id, addrs):
    end = time.time() + seconds
    seq = 0
    acked = 0
    with open(acked_path, "a") as out:
        while time.time() < end:
            seq += 1
            key = f"p{client_id}-{seq}"
            value = f"v{seq}"
            if os.environ.get("PL_PROTOCOL") == "single":
                line = f"PUT {key} {value}"
            else:
                line = f"PUT {client_id} {seq} {key} {value}"
            reply = request(addrs, line, time.time() + 3)
            if reply == "OK":
                out.write(f"{key} {value}\n")
                out.flush()
                os.fsync(out.fileno())
                acked += 1
    print(f"client {client_id}: {acked} acknowledged of {seq} sent")


def check(acked_path, addrs):
    expected = {}
    with open(acked_path) as f:
        for line in f:
            k, v = line.split()
            expected[k] = v
    lost = []
    for k, v in expected.items():
        reply = request(addrs, f"GET {k}", time.time() + 10)
        if reply != f"VALUE {v}":
            lost.append((k, v, reply))
    print(f"checked {len(expected)} acknowledged writes, {len(lost)} lost")
    for k, v, r in lost[:10]:
        print(f"  lost {k}={v}: got {r!r}")
    return 1 if lost else 0


def main():
    mode = sys.argv[1]
    if mode == "write":
        write(sys.argv[2], float(sys.argv[3]), int(sys.argv[4]), sys.argv[5:])
        return 0
    if mode == "check":
        return check(sys.argv[2], sys.argv[3:])
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
