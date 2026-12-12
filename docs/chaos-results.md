# Chaos results

Appended by `scripts/run_chaos.sh`, one row per run, from each run's
`summary.txt`. See [chaos.md](chaos.md) for what the tests do and what a
verdict does and does not mean.

| date (UTC) | commit | tree | test | seed | seconds | faults | ops | ambiguous | verdict | exit |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2026-12-12 14:05 | 542e435 | clean | network_partition | 1 | 120 | 40 | 746 | 160 | linearizable | 0 |
| 2026-12-12 14:06 | 542e435 | clean | node_kill | 1 | 120 |  |  |  | (no summary; see /Users/vaishak/Desktop/projects/b1_distributed_kv_search/build/chaos-runs/node_kill-1-20261212T140525/stdout.txt) | 2 |
| 2026-12-12 14:14 | 542e435 | clean | network_partition | 2 | 120 | 41 | 864 | 156 | linearizable | 0 |
| 2026-12-12 14:15 | 542e435 | clean | node_kill | 2 | 120 |  |  |  | (no summary; see /Users/vaishak/Desktop/projects/b1_distributed_kv_search/build/chaos-runs/node_kill-2-20261212T141452/stdout.txt) | 2 |
| 2026-12-12 14:24 | 542e435 | clean | network_partition | 3 | 120 | 40 | 160 | 160 | linearizable | 0 |
| 2026-12-12 14:24 | 542e435 | clean | node_kill | 3 | 120 |  |  |  | (no summary; see /Users/vaishak/Desktop/projects/b1_distributed_kv_search/build/chaos-runs/node_kill-3-20261212T142415/stdout.txt) | 2 |
| 2026-12-12 14:33 | 542e435 | clean | network_partition | 4 | 120 | 39 | 164 | 164 | linearizable | 0 |
| 2026-12-12 14:42 | 542e435 | clean | node_kill | 4 | 120 | 43 | 6209 | 96 | linearizable | 0 |
| 2026-12-12 14:50 | 542e435 | clean | network_partition | 5 | 120 | 38 | 547 | 156 | linearizable | 0 |
| 2026-12-12 14:51 | 542e435 | clean | node_kill | 5 | 120 |  |  |  | (no summary; see /Users/vaishak/Desktop/projects/b1_distributed_kv_search/build/chaos-runs/node_kill-5-20261212T145048/stdout.txt) | 2 |
| 2026-12-12 17:30 | 2d03112 | clean | network_partition | 1 | 120 | 40 | 19877 | 0 | linearizable | 0 |
| 2026-12-12 17:38 | 2d03112 | clean | node_kill | 1 | 120 | 38 | 13489 | 68 | linearizable | 0 |
| 2026-12-12 17:40 | 2d03112 | clean | network_partition | 2 | 120 | 41 | 17495 | 0 | linearizable | 0 |
| 2026-12-12 17:42 | 2d03112 | clean | node_kill | 2 | 120 | 41 | 13680 | 20 | linearizable | 0 |
| 2026-12-12 17:44 | 2d03112 | clean | network_partition | 3 | 120 | 40 | 15897 | 0 | linearizable | 0 |
| 2026-12-12 17:46 | 2d03112 | clean | node_kill | 3 | 120 | 39 | 17697 | 0 | linearizable | 0 |
| 2026-12-12 17:48 | 2d03112 | clean | network_partition | 4 | 120 | 39 | 15387 | 0 | linearizable | 0 |
| 2026-12-12 17:51 | 2d03112 | clean | node_kill | 4 | 120 | 43 | 17603 | 4 | linearizable | 0 |
| 2026-12-12 17:53 | 2d03112 | clean | network_partition | 5 | 120 | 38 | 15593 | 0 | linearizable | 0 |
| 2026-12-12 17:55 | 2d03112 | clean | node_kill | 5 | 120 | 40 | 19110 | 4 | linearizable | 0 |
