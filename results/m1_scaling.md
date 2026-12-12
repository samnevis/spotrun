# M1 scaling: 10k tasks of ~5 ms, no failures

Generated 2026-12-11 20:41 by `make bench` on darwin/arm64 with 10 logical CPUs.
Real processes on localhost: 1 coordinator + N worker processes talking HTTP/JSON.
Each task is a chain of 100000 SHA-256 hashes, 4.45 ms on one core. Lease TTL 2s.
Ideal throughput = workers / per-task cost (perfect scaling, zero coordination cost).
Every committed result is recomputed and checked after the run.

| workers | tasks | makespan (s) | tasks/s | ideal tasks/s | efficiency | verified | wrong | lost | retried | tasks per worker (min-max) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 10000 | 42.96 | 233 | 225 | 104% | 10000 | 0 | 0 | 0 | 10000-10000 |
| 2 | 10000 | 23.53 | 425 | 449 | 95% | 10000 | 0 | 0 | 0 | 4999-5001 |
| 4 | 10000 | 11.92 | 839 | 899 | 93% | 10000 | 0 | 0 | 0 | 2499-2501 |
| 8 | 10000 | 7.84 | 1276 | 1797 | 71% | 10000 | 0 | 0 | 0 | 1241-1265 |

Notes:
- Ideal throughput assumes every core is as fast as the one used for calibration. This machine has 4 performance and 6 efficiency cores, so with more than 4 workers some run on slower cores and efficiency drops for that reason too.
- No failures are injected in M1, so lost, wrong and retried must all be 0.
