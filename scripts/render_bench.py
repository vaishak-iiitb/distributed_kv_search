#!/usr/bin/env python3
"""Renders docs/benchmarks.md (and its charts) from the kv_bench CSV.

    python3 scripts/render_bench.py <benchmarks.csv> <benchmarks.md> <chart dir>

Every number in the output is computed here from the CSV rows that kv_bench
wrote. Nothing is typed by hand. For each cell (config, workload, distribution,
fsync) it reports the number of runs, mean and sample standard deviation of
ops/s, the coefficient of variation, the min-max range, and the median across
runs of each run's p50/p99/p99.9 latency.
"""
import csv
import math
import os
import statistics
import sys
from collections import defaultdict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter  # noqa: E402

CONFIG_ORDER = ["engine", "raft3", "raft5", "sharded", "inproc-readindex", "inproc-local"]
CONFIG_LABEL = {
    "engine": "engine (1 node, no network)",
    "raft3": "3-node Raft",
    "raft5": "5-node Raft",
    "sharded": "3 shards x 3 (router)",
    "inproc-readindex": "in-process, ReadIndex read",
    "inproc-local": "in-process, local read (unsafe)",
}
WORKLOAD_LABEL = {"r100": "100% read", "r50": "50% read / 50% write", "r0": "100% write"}
SERIES = {"uniform": "#257de0", "zipf": "#f47230"}  # categorical slots 1 and 2
TEXT = "#191919"
TEXT2 = "#666666"
GRID = "#e5e5e5"


def load(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def cells(rows):
    groups = defaultdict(list)
    for r in rows:
        key = (r["config"], r["workload"], r["dist"], r["fsync"], int(r["threads"]))
        groups[key].append(r)
    out = {}
    for key, rs in groups.items():
        ops = [float(r["ops_per_sec"]) for r in rs]
        mean = statistics.mean(ops)
        sd = statistics.stdev(ops) if len(ops) > 1 else 0.0
        out[key] = {
            "n": len(rs),
            "mean": mean,
            "sd": sd,
            "cv": 100.0 * sd / mean if mean else 0.0,
            "min": min(ops),
            "max": max(ops),
            "p50": statistics.median(float(r["p50_us"]) for r in rs),
            "p99": statistics.median(float(r["p99_us"]) for r in rs),
            "p999": statistics.median(float(r["p999_us"]) for r in rs),
            "p99_max": max(float(r["p99_us"]) for r in rs),
            "errors": sum(int(r["errors"]) for r in rs),
        }
    return out


def compare(a, b, a_name, b_name):
    """One sentence comparing two cells' throughput, honest about overlap."""
    ratio = b["mean"] / a["mean"] if a["mean"] else float("nan")
    if a["max"] >= b["min"] and b["max"] >= a["min"]:
        return (f"The min-max ranges overlap ({fmt_ops(a['min'])}-{fmt_ops(a['max'])} vs "
                f"{fmt_ops(b['min'])}-{fmt_ops(b['max'])} ops/s), so the {ratio:.1f}x difference of the means "
                f"is within run-to-run noise on this machine: {b_name} is not shown to be faster than {a_name}.")
    return (f"{b_name} ran at {ratio:.1f}x the throughput of {a_name} (means of {b['n']} and {a['n']} runs; "
            f"the min-max ranges do not overlap).")


def drift(rows):
    """Per run index: the median over cells of (this run's ops/s / the cell's mean)."""
    by_cell = defaultdict(list)
    for r in rows:
        by_cell[(r["config"], r["workload"], r["dist"], r["fsync"], r["threads"])].append(r)
    ratios = defaultdict(list)
    for rs in by_cell.values():
        mean = statistics.mean(float(r["ops_per_sec"]) for r in rs)
        if not mean:
            continue
        for r in rs:
            ratios[int(r["run"])].append(float(r["ops_per_sec"]) / mean)
    lines = ["| run (round) | cells | median of run / cell mean | lowest | highest |", "| --- | --- | --- | --- | --- |"]
    for run in sorted(ratios):
        v = ratios[run]
        lines.append(f"| {run} | {len(v)} | {statistics.median(v):.2f} | {min(v):.2f} | {max(v):.2f} |")
    return "\n".join(lines)


def fmt_ops(x):
    return f"{x:,.0f}"


def fmt_us(x):
    return f"{x / 1000:.2f} ms" if x >= 1000 else f"{x:.0f} us"


def ordered(keys):
    return sorted(keys, key=lambda k: (CONFIG_ORDER.index(k[0]) if k[0] in CONFIG_ORDER else 99,
                                       ["r100", "r50", "r0"].index(k[1]), k[2], k[3], k[4]))


def table(stats, keys):
    lines = [
        "| config | workload | dist | fsync | threads | runs | ops/s mean | sd | CV | min-max | p50 | p99 | p99.9 | errors |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for k in ordered(keys):
        s = stats[k]
        lines.append(
            f"| {k[0]} | {k[1]} | {k[2]} | {k[3]} | {k[4]} | {s['n']} | {fmt_ops(s['mean'])} | {fmt_ops(s['sd'])} | "
            f"{s['cv']:.1f}% | {fmt_ops(s['min'])}-{fmt_ops(s['max'])} | {fmt_us(s['p50'])} | "
            f"{fmt_us(s['p99'])} | {fmt_us(s['p999'])} | {s['errors']} |")
    return "\n".join(lines)


def style(ax):
    ax.set_facecolor("white")
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=TEXT2, labelsize=8)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def grouped_chart(stats, configs, threads, metric, ylabel, path, title):
    """Small multiples, one panel per workload; bars = uniform / zipf."""
    fig, axes = plt.subplots(1, 3, figsize=(12, 3.8), sharey=True)
    width = 0.38
    for ax, workload in zip(axes, ["r100", "r50", "r0"]):
        style(ax)
        xs = list(range(len(configs)))
        for i, dist in enumerate(["uniform", "zipf"]):
            vals, lo, hi = [], [], []
            for c in configs:
                s = stats.get((c, workload, dist, "on", threads))
                if s is None:
                    vals.append(float("nan"))
                    lo.append(0)
                    hi.append(0)
                    continue
                if metric == "ops":
                    vals.append(s["mean"])
                    lo.append(s["mean"] - s["min"])
                    hi.append(s["max"] - s["mean"])
                else:
                    vals.append(s["p99"] / 1000.0)
                    lo.append(0)
                    hi.append(0)
            offs = [x + (i - 0.5) * (width + 0.02) for x in xs]
            ax.bar(offs, vals, width=width, color=SERIES[dist], label=dist, edgecolor="white", linewidth=2)
            if metric == "ops":
                ax.errorbar(offs, vals, yerr=[lo, hi], fmt="none", ecolor=TEXT2, elinewidth=1, capsize=2)
        ax.set_yscale("log")
        ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1.0, 2.0, 5.0)))
        ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:,.0f}" if v >= 1 else f"{v:g}"))
        ax.yaxis.set_minor_formatter(NullFormatter())
        ax.set_xticks(xs)
        ax.set_xticklabels([c for c in configs], rotation=0, fontsize=8, color=TEXT)
        ax.set_title(WORKLOAD_LABEL[workload], fontsize=10, color=TEXT)
    # Log axis floor: one decade-step below the smallest bar, not wherever
    # matplotlib's autoscale lands.
    smallest = min((b.get_height() for ax in axes for b in ax.patches if b.get_height() > 0), default=1)
    axes[0].set_ylim(bottom=10 ** math.floor(math.log10(smallest * 0.5)))
    axes[0].set_ylabel(ylabel, color=TEXT, fontsize=9)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper right", ncol=2, frameon=False, fontsize=9, labelcolor=TEXT)
    fig.suptitle(title, fontsize=11, color=TEXT, x=0.01, ha="left")
    fig.tight_layout(rect=(0, 0, 1, 0.97))
    fig.savefig(path, dpi=130, facecolor="white")
    plt.close(fig)


def main():
    if len(sys.argv) != 4:
        print(__doc__, file=sys.stderr)
        return 2
    csv_path, md_path, chart_dir = sys.argv[1:]
    rows = load(csv_path)
    if not rows:
        print("no rows", file=sys.stderr)
        return 1
    stats = cells(rows)
    os.makedirs(chart_dir, exist_ok=True)

    commits = sorted({r["commit"] for r in rows})
    machines = sorted({r["machine"] for r in rows})
    cpus = sorted({r["cpus"] for r in rows})
    builds = sorted({r["build"] for r in rows})
    threads = sorted({r["threads"] for r in rows})
    seconds = sorted({r["seconds"] for r in rows})
    warmups = sorted({r["warmup"] for r in rows})
    keys = sorted({r["keys"] for r in rows})
    vsize = sorted({r["value_size"] for r in rows})
    seeds = sorted({int(r["seed"]) for r in rows})

    # The main matrix's thread count: the most common one in the CSV.
    T = statistics.mode(int(r["threads"]) for r in rows)
    main_configs = [c for c in ["engine", "raft3", "raft5", "sharded"] if any(k[0] == c for k in stats)]
    rel = os.path.relpath(chart_dir, os.path.dirname(md_path))
    grouped_chart(stats, main_configs, T, "ops", "ops/s (log scale)", os.path.join(chart_dir, "throughput.png"),
                  "Throughput, mean of runs (whiskers: min-max)")
    grouped_chart(stats, main_configs, T, "p99", "p99 latency, ms (log scale)", os.path.join(chart_dir, "p99.png"),
                  "p99 latency, median of runs")

    main_keys = [k for k in stats if k[0] in main_configs and k[3] == "on" and k[4] == T]
    ri_keys = [k for k in stats if k[0] in ("inproc-readindex", "inproc-local") and k[4] == T]
    fs_keys = [k for k in stats if k[0] == "raft3" and k[1] == "r0" and k[2] == "uniform" and k[4] == T]
    scale_keys = [k for k in stats if k[0] in ("raft3", "sharded") and k[1] == "r50" and k[2] == "uniform"
                  and k[3] == "on" and any(j[4] != T for j in stats if j[0] == k[0] and j[1] == "r50")]

    out = []
    out.append("# Benchmarks\n")
    out.append("Generated by `scripts/render_bench.py` from [benchmarks.csv](benchmarks.csv), which "
               "`scripts/run_bench.sh` wrote. Do not edit by hand; rerun the script.\n")
    out.append("## Setup\n")
    out.append(f"- Machine: {', '.join(machines)}; {', '.join(cpus)} hardware threads")
    out.append(f"- Build: {', '.join(builds)}; commit {', '.join(commits)}")
    out.append(f"- Closed loop: {T} client threads (the scaling section also uses "
               f"{', '.join(t for t in threads if int(t) != T) or 'no other count'}), one request outstanding per thread")
    out.append(f"- {', '.join(seconds)} s measured per run after {', '.join(warmups)} s warm-up (warm-up "
               "operations are not counted)")
    out.append(f"- {', '.join(keys)} keys (`key%08d`), {', '.join(vsize)}-byte values, all written once before "
               "measuring")
    out.append(f"- Seeds {seeds[0]}-{seeds[-1]}: run i uses seed i, so the key sequences repeat across configs")
    out.append(f"- {len(rows)} runs in total; each cell below was run {min(s['n'] for s in stats.values())}-"
               f"{max(s['n'] for s in stats.values())} times, interleaved with the other cells")
    out.append("- Everything on one machine over loopback: no real network latency, and clients compete "
               "with servers for the same cores\n")
    out.append("Workloads: `r100` 100% GET, `r50` 50% GET / 50% PUT, `r0` 100% PUT. `uniform` picks "
               "keys uniformly; `zipf` uses Zipf(s = 0.99), so a few keys get most requests.\n")
    out.append("## What is being measured\n")
    out.append("- `engine`: one `KVEngine` called directly from the client threads. No network, no Raft, "
               "and its WAL is never fsync'd, so this is an upper bound for the storage layer alone, not a "
               "comparable database configuration.")
    out.append("- `raft3`, `raft5`: real `kv_metadata_server` processes forming one Raft group. Clients use "
               "`RaftGroupClient`: one TCP connection per request (LineClient), linearizable GETs (no-op "
               "barrier plus a ReadIndex round), PUTs acknowledged after commit and apply.")
    out.append("- `sharded`: 3 metadata servers and 3 shards of 3 `kv_shard_server` processes, 12 processes. "
               "Clients use `ClientRouter`.")
    out.append("- Each server's client port runs requests on a 4-thread pool "
               "([phase3/transport-starvation.md](phase3/transport-starvation.md)), so at most 4 requests "
               "per node are in progress and the rest queue. In the Raft configs every request goes to the "
               "leader, so a single group is capped at 4 concurrent requests whatever the client count.\n")
    out.append("## Throughput and tail latency\n")
    out.append(f"![throughput]({rel}/throughput.png)\n")
    out.append(f"![p99 latency]({rel}/p99.png)\n")
    out.append(table(stats, main_keys) + "\n")

    if ri_keys:
        out.append("## Cost of linearizable reads (ReadIndex vs local read)\n")
        out.append("Three `RaftNode`s in the benchmark process; 100% GET, uniform. `inproc-readindex` "
                   "calls the leader's `GetFromLeader` (waits for a heartbeat round acknowledged by a "
                   "majority). `inproc-local` calls the leader's plain `Get`, which is NOT linearizable "
                   "(a deposed leader would serve stale data) and is measured only to price ReadIndex. No "
                   "client TCP hop in either.\n")
        out.append(table(stats, ri_keys) + "\n")
        a = stats.get(("inproc-readindex", "r100", "uniform", "on", T))
        b = stats.get(("inproc-local", "r100", "uniform", "on", T))
        if a and b and a["mean"] > 0:
            out.append(compare(a, b, "ReadIndex reads", "Local reads") +
                       f" Median p50: {fmt_us(a['p50'])} with ReadIndex, {fmt_us(b['p50'])} local.\n")

    if len(fs_keys) > 1:
        out.append("## fsync ablation (UNSAFE configuration, for measurement only)\n")
        out.append("`raft3`, 100% PUT, uniform. `fsync off` runs the servers with `KV_UNSAFE_NO_FSYNC=1`, "
                   "which skips the fsync of Raft's term/vote and log files. **That configuration can lose "
                   "acknowledged writes on a crash and breaks Raft's safety; it exists only to show what "
                   "fsync costs.** On macOS, `fsync()` hands data to the drive but does not force the "
                   "drive's own cache to stable storage (that takes `F_FULLFSYNC`, which this code does not "
                   "use), so even `fsync on` here is weaker than a power-loss guarantee.\n")
        out.append(table(stats, fs_keys) + "\n")
        on = stats.get(("raft3", "r0", "uniform", "on", T))
        off = stats.get(("raft3", "r0", "uniform", "off", T))
        if on and off and on["mean"] > 0:
            out.append(compare(on, off, "fsync on", "fsync off") +
                       f" Median p50: {fmt_us(on['p50'])} with fsync, {fmt_us(off['p50'])} without.\n")

    if scale_keys:
        out.append("## Does sharding scale? (more client threads)\n")
        out.append("A closed loop cannot go faster than threads / mean latency (Little's law). With "
                   f"{T} threads and requests that take around a millisecond, the main matrix is capped "
                   "near that limit by its own clients, so it cannot show what sharding adds. These cells repeat "
                   "`raft3` and `sharded` at 50% read / 50% write with more threads. One Raft group "
                   "serves every request on its leader's 4-thread client pool; three shards have three "
                   "leaders.\n")
        out.append(table(stats, scale_keys) + "\n")
        for c in ("raft3", "sharded"):
            lo = stats.get((c, "r50", "uniform", "on", T))
            hi_t = max((k[4] for k in scale_keys if k[0] == c), default=None)
            hi = stats.get((c, "r50", "uniform", "on", hi_t)) if hi_t else None
            if lo and hi and hi_t != T:
                out.append(f"- `{c}`, {T} -> {hi_t} threads: " + compare(lo, hi, f"{T} threads", f"{hi_t} threads"))
        r = stats.get(("raft3", "r50", "uniform", "on", max((k[4] for k in scale_keys), default=T)))
        sh = stats.get(("sharded", "r50", "uniform", "on", max((k[4] for k in scale_keys), default=T)))
        if r and sh:
            out.append(f"- At {max(k[4] for k in scale_keys)} threads, `raft3` vs `sharded`: "
                       + compare(r, sh, "one Raft group", "three shards"))
        out.append("")
    out.append("## Drift of the machine between rounds\n")
    out.append("Each round runs every cell once, in the same order, so a round that is slow everywhere points "
               "at the machine (background work, heat), not at a configuration. A value below 1 means that "
               "round was slower than the cell's mean.\n")
    out.append(drift(rows) + "\n")
    out.append("## Reading these numbers\n")
    out.append("- CV is the run-to-run coefficient of variation of ops/s. A cell with a high CV is "
               "sensitive to what else the machine was doing; compare cells only when the gap is well "
               "outside both ranges.")
    out.append("- Errors are operations that did not succeed within the client's timeout during the "
               "measured window; they are excluded from ops/s and latency.")
    out.append("- These are single-machine loopback numbers for this code at this commit. They are not a "
               "prediction for a multi-machine deployment.")
    with open(md_path, "w") as f:
        f.write("\n".join(out) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
