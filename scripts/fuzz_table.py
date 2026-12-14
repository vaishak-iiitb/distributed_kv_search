#!/usr/bin/env python3
"""Phase 5 (M6). Turns fuzz run directories (scripts/fuzz_run.sh) into the
markdown table in docs/fuzzing.md.

    scripts/fuzz_table.py fuzz/runs/<stamp> [more run dirs...]

Per target and run: seconds, executions, exec/s, coverage (edges, from
libFuzzer's last "cov:" line), corpus size, peak RSS, and the result
(the crash kind and artifact name, or "no crash").
"""
import os
import re
import sys


def parse_meta(run):
    meta = {}
    path = os.path.join(run, "meta.txt")
    if os.path.exists(path):
        for line in open(path):
            if "=" in line:
                k, v = line.rstrip("\n").split("=", 1)
                meta[k] = v
    return meta


def parse_log(path):
    text = open(path, errors="replace").read()
    stats = dict(re.findall(r"^stat::(\w+):\s+(\d+)", text, re.M))
    cov = ft = corp = ""
    for m in re.finditer(r"^#\d+\s+\w+\s+cov: (\d+) ft: (\d+) corp: (\d+)", text, re.M):
        cov, ft, corp = m.groups()
    result = "no crash"
    kind = re.search(r"ERROR: libFuzzer: ([\w-]+)|ERROR: AddressSanitizer: ([\w-]+)|"
                     r"runtime error: (.*)|FUZZ_CHECK failed: (.*) at", text)
    if kind:
        result = next(g for g in kind.groups() if g)
        art = re.search(r"Test unit written to (\S+)", text)
        if art:
            result += " (" + os.path.basename(art.group(1)) + ")"
    return {
        "execs": int(stats.get("number_of_executed_units", 0)),
        "rate": int(stats.get("average_exec_per_sec", 0)),
        "rss": stats.get("peak_rss_mb", ""),
        "cov": cov, "ft": ft, "corp": corp, "result": result,
    }


def main(runs):
    print("| Run | Target | Time limit (s) | Executions | exec/s | Edges (cov) | Features | Corpus | Peak RSS MiB | Result |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---|")
    total_execs = 0
    total_secs = 0
    for run in runs:
        meta = parse_meta(run)
        secs = int(meta.get("secs", "0"))
        stamp = os.path.basename(os.path.normpath(run))
        for name in sorted(os.listdir(run)):
            if not (name.startswith("fuzz_") and name.endswith(".log")):
                continue
            r = parse_log(os.path.join(run, name))
            total_execs += r["execs"]
            if r["result"] == "no crash":
                total_secs += secs  # a crashed run stops early; not counted
            print(f"| {stamp} | {name[:-4]} | {secs} | {r['execs']:,} | {r['rate']:,} | "
                  f"{r['cov']} | {r['ft']} | {r['corp']} | {r['rss']} | {r['result']} |")
    print()
    print(f"Total: {total_execs:,} executions in {total_secs / 3600:.2f} target-hours "
          f"of runs that did not crash (one core per target; runs that crashed\n"
          f"stopped at the crash and are not counted).")
    for run in runs:
        meta = parse_meta(run)
        if meta.get("commit", "unknown") == "unknown":
            meta["dirty"] = "unknown"  # no git where it ran: the count means nothing
        print(f"`{os.path.basename(os.path.normpath(run))}`: {meta.get('compiler', '?')}, "
              f"commit {meta.get('commit', '?')}, uncommitted files in src/ fuzz/: {meta.get('dirty', '?')}.")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    main(sys.argv[1:])
