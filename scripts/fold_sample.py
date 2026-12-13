#!/usr/bin/env python3
"""Fold macOS `sample` output into stacks, a leaf-category table and a flame graph.

    scripts/fold_sample.py <out-dir> <label>=<file.sample>[,<file.sample>...] [...]

`sample <pid> <seconds>` records every thread's stack every millisecond,
running or blocked. So the counts are thread wall time, not only CPU time:
a thread waiting in fsync() or on a condition variable shows up as such. That
is what this analysis needs (where do requests WAIT?), but it means an idle
thread counts as much as a busy one. The category table therefore separates
"blocked" categories (fsync, cv wait, socket wait, sleep) from "running".

Writes, for each label:
  <out-dir>/<label>.folded   one line per stack: frames joined by ';', count
  <out-dir>/<label>.svg      a flame graph (no third-party code; see render_svg)
and prints a Markdown table of leaf categories per label (sample counts and %).
"""
import html
import re
import sys
from collections import defaultdict

LINE = re.compile(r"^(?P<lead>[ +!:|]*)(?P<count>\d+) (?P<name>.*)$")


def clean(name):
    # "write  (in libsystem_kernel.dylib) + 8,0  [0x..]" -> "write"
    # "raft::RaftNode::DrivingLoop()  (in kv_shard_server) + 40  [0x..]" -> that symbol
    name = re.sub(r"\s+\(in [^)]*\).*$", "", name)
    name = re.sub(r"\s+\[0x[0-9a-f,x]+\]$", "", name)
    name = re.sub(r"\s+load address.*$", "", name)
    return name.strip().replace(";", ",")


def parse(path):
    """Returns {stack tuple: self count} for one `sample` report."""
    lines = open(path, errors="replace").read().splitlines()
    try:
        start = lines.index("Call graph:") + 1
    except ValueError:
        sys.exit(f"{path}: no 'Call graph:' section")
    nodes = []  # (depth, count, name)
    for ln in lines[start:]:
        if not ln.strip():
            break
        m = LINE.match(ln)
        if not m:
            continue
        depth = len(m.group("lead"))
        name = m.group("name")
        if name.startswith("Thread_"):
            name = "thread"  # thread ids differ between runs; merge them
        nodes.append((depth, int(m.group("count")), clean(name)))

    stacks = defaultdict(int)
    path_stack = []  # (depth, count, name, child_total)
    def close_until(depth):
        while path_stack and path_stack[-1][0] >= depth:
            d, c, n, child = path_stack.pop()
            self_count = c - child
            if self_count > 0:
                stacks[tuple(p[2] for p in path_stack) + (n,)] += self_count
    for depth, count, name in nodes:
        close_until(depth)
        if path_stack:
            pd, pc, pn, pchild = path_stack[-1]
            path_stack[-1] = (pd, pc, pn, pchild + count)
        path_stack.append((depth, count, name, 0))
    close_until(-1)
    return stacks


CATEGORIES = [
    # (category, test on the leaf frame and the whole stack)
    ("fsync", lambda leaf, s: leaf in ("fsync", "fcntl") or any(f.startswith("fsync") for f in s[-3:])),
    ("cv / mutex wait", lambda leaf, s: "psynch_cvwait" in leaf or "psynch_mutexwait" in leaf or "ulock_wait" in leaf),
    ("socket wait (poll/accept/read)", lambda leaf, s: leaf in ("poll", "__accept", "accept", "read", "__recvfrom", "recv", "select", "kevent")),
    ("socket send/connect/close", lambda leaf, s: leaf in ("write", "__sendto", "sendto", "send", "__connect", "connect", "close", "__close_nocancel", "shutdown", "__socket", "socket", "setsockopt")),
    ("file write/open/rename", lambda leaf, s: leaf in ("__open", "open", "__open_nocancel", "rename", "__rename", "unlink", "pwrite", "__pwrite_nocancel", "__write_nocancel", "lseek", "fstat", "__fstat")),
    ("sleep", lambda leaf, s: leaf in ("__semwait_signal", "nanosleep", "usleep")),
    ("thread start/exit", lambda leaf, s: leaf.startswith("thread_start") or leaf.startswith("_pthread") or "bsdthread" in leaf),
]


def categorize(stack):
    leaf = stack[-1]
    for cat, test in CATEGORIES:
        if test(leaf, stack):
            return cat
    return "running (other)"


def render_svg(stacks, title, path, width=1200, row=16):
    """An icicle-style flame graph: root at the top, width = samples."""
    tree = {}
    for stack, count in stacks.items():
        node = tree
        for f in stack:
            node = node.setdefault(f, {"_n": 0, "_c": {}})
            node["_n"] += count
            node = node["_c"]
    total = sum(stacks.values()) or 1
    rects = []
    max_depth = [0]

    def walk(children, x, depth):
        for name, info in sorted(children.items()):
            w = info["_n"] / total * width
            if w >= 0.3:
                rects.append((x, depth, w, name, info["_n"]))
                max_depth[0] = max(max_depth[0], depth)
                walk(info["_c"], x, depth + 1)
            x += w

    walk(tree, 0.0, 0)
    height = (max_depth[0] + 3) * row
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
           f'font-family="monospace" font-size="11">',
           f'<text x="4" y="12">{html.escape(title)} ({total} samples; hover for names)</text>']
    for x, depth, w, name, n in rects:
        y = (depth + 1) * row + 4
        hue = (hash(name) % 40) + 10
        out.append(f'<g><title>{html.escape(name)}: {n} samples ({n / total:.1%})</title>'
                   f'<rect x="{x:.2f}" y="{y}" width="{w:.2f}" height="{row - 1}" '
                   f'fill="hsl({hue},80%,62%)"/>')
        if w > 40:
            chars = int(w / 6.6)
            label = name if len(name) <= chars else name[: max(chars - 2, 1)] + ".."
            out.append(f'<text x="{x + 2:.2f}" y="{y + 11}">{html.escape(label)}</text>')
        out.append("</g>")
    out.append("</svg>")
    open(path, "w").write("\n".join(out))


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    out_dir = sys.argv[1]
    per_label = {}
    for arg in sys.argv[2:]:
        label, paths = arg.split("=", 1)
        stacks = defaultdict(int)
        for path in paths.split(","):  # several files under one label are summed
            for stack, count in parse(path).items():
                stacks[stack] += count
        per_label[label] = stacks
        with open(f"{out_dir}/{label}.folded", "w") as f:
            for stack, count in sorted(stacks.items(), key=lambda kv: -kv[1]):
                f.write(";".join(stack) + f" {count}\n")
        render_svg(stacks, label, f"{out_dir}/{label}.svg")

    cats = [c for c, _ in CATEGORIES] + ["running (other)"]
    print("| process | " + " | ".join(cats) + " | samples |")
    print("|---|" + "---|" * (len(cats) + 1))
    for label, stacks in per_label.items():
        by = defaultdict(int)
        for stack, count in stacks.items():
            by[categorize(stack)] += count
        total = sum(by.values()) or 1
        cells = [f"{by[c] / total:.0%}" for c in cats]
        print(f"| {label} | " + " | ".join(cells) + f" | {total} |")

    print()
    for label, stacks in per_label.items():
        running = defaultdict(int)
        for stack, count in stacks.items():
            if categorize(stack) == "running (other)":
                # attribute to the deepest frame from this project
                own = [f for f in stack if "::" in f and not f.startswith("std::")]
                running[own[-1] if own else stack[-1]] += count
        top = sorted(running.items(), key=lambda kv: -kv[1])[:8]
        if top:
            print(f"Top running frames, {label}: " + "; ".join(f"{n} ({c})" for n, c in top))


if __name__ == "__main__":
    main()
