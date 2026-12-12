# M1 coordinator ceiling: 20k empty tasks, no failures

Generated 2026-12-11 20:42 by `make bench` on darwin/arm64 with 10 logical CPUs.
Real processes on localhost: 1 coordinator + N worker processes talking HTTP/JSON.
Each task is a chain of 0 SHA-256 hashes, 0.00 ms on one core. Lease TTL 2s.
Ideal throughput = workers / per-task cost (perfect scaling, zero coordination cost).
Every committed result is recomputed and checked after the run.

| workers | tasks | makespan (s) | tasks/s | ideal tasks/s | efficiency | verified | wrong | lost | retried | tasks per worker (min-max) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 20000 | 1.37 | 14627 | n/a | n/a | 20000 | 0 | 0 | 0 | 20000-20000 |
| 4 | 20000 | 0.79 | 25380 | n/a | n/a | 20000 | 0 | 0 | 0 | 4973-5017 |
| 8 | 20000 | 0.62 | 32134 | n/a | n/a | 20000 | 0 | 0 | 0 | 2435-2537 |
| 16 | 20000 | 0.49 | 40521 | n/a | n/a | 20000 | 0 | 0 | 0 | 1054-1412 |

Notes:
- Ideal throughput assumes every core is as fast as the one used for calibration. This machine has 4 performance and 6 efficiency cores, so with more than 4 workers some run on slower cores and efficiency drops for that reason too.
- No failures are injected in M1, so lost, wrong and retried must all be 0.
