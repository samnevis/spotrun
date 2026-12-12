# spotrun

A fault-tolerant job scheduler for workers that can die at any moment (spot instances, preempted
VMs, `kill -9`). A coordinator hands out tasks as leases, workers heartbeat while they work, and
expired leases are retried elsewhere. Fencing tokens make sure only one result per task is ever
committed, even if a worker that was presumed dead comes back.

See [PLAN.md](PLAN.md) for the full design and milestones.

## Status

| Milestone | State |
|---|---|
| M1 happy path: leases, heartbeats, fencing tokens, retries, dead-letter list, CLI, multi-process benchmark | **done** |
| M2 chaos harness: kill / pause workers, delay commits, retry backoff, correctness checker | **done** |
| M3 checkpoints and graceful preemption (SIGTERM) | next |
| M4 coordinator write-ahead log and restart recovery | |
| M5 scheduling policies (priority, fair share) | |

## How it works (M1)

- **Leases.** `POST /lease` gives a worker the oldest pending task for `lease-ttl` (default 2 s).
  The worker heartbeats every TTL/3. If heartbeats stop, the coordinator puts the task back on the
  queue; after `max-attempts` it goes to the dead-letter list instead of retrying forever.
- **Fencing tokens.** Every lease gets a number from a counter that only goes up. Heartbeats and
  commits must carry the current lease's token, so a stalled worker's late commit is rejected
  (409) and cannot overwrite the retry's result. Execution is at-least-once; committed results
  are exactly-once.
- **Idempotent commits.** Repeating a commit that already succeeded is a no-op, so workers retry
  commits safely after a network error.
- **Workers abandon lost leases.** If a heartbeat comes back 409, the worker cancels the task and
  does not commit.
- **Verifiable workload.** Each synthetic task is a chain of SHA-256 hashes from a seed, so every
  committed result can be recomputed and checked.

## Results (M1, no failures injected)

Apple M-series laptop (4 performance + 6 efficiency cores). Real processes: 1 coordinator plus N
worker processes over localhost HTTP/JSON. Every result was recomputed after each run.

**Scaling**, 10,000 tasks of ~4.5 ms ([results/m1_scaling.md](results/m1_scaling.md)):

| workers | makespan | tasks/s | % of ideal | lost / wrong / retried |
|---:|---:|---:|---:|---:|
| 1 | 43.0 s | 233 | 104% | 0 / 0 / 0 |
| 2 | 23.5 s | 425 | 95% | 0 / 0 / 0 |
| 4 | 11.9 s | 839 | 93% | 0 / 0 / 0 |
| 8 | 7.8 s | 1,276 | 71% | 0 / 0 / 0 |

**Coordinator ceiling**, 20,000 empty tasks, so only scheduling and HTTP cost is measured
([results/m1_ceiling.md](results/m1_ceiling.md)): 14.6k tasks/s with 1 worker (about 70 µs per
lease + commit round trip) up to 40.5k tasks/s with 16 workers.

What this shows: at 8 workers the job needs about 1.3k tasks/s, around 3% of what the coordinator
can hand out, so the drop to 71% of ideal comes from the workers' CPUs (beyond 4 workers some run
on efficiency cores, and the coordinator and benchmark share the same machine), not from the
coordinator. The 104% at 1 worker is calibration noise in the single-core per-task cost.

## Results (M2, failures injected)

Same machine. 1 coordinator + 8 worker processes, a job of 400 tasks of ~440 ms each, lease TTL
1 s, retry backoff 50 ms doubling per attempt. Faults arrive as a Poisson process
([results/m2.md](results/m2.md)):

- **kill**: SIGKILL with no warning, like a spot reclaim; a replacement worker starts 0.5 s later.
- **pause**: SIGSTOP for 2 s, then SIGCONT, like a GC pause or network partition. The worker wakes
  up believing it still owns its task.
- **delayed commit**: a finished result is held 2 s before it is sent, so it arrives after the
  task was retried elsewhere.

After every run a checker reads each task's full attempt history and recomputes every result.

| faults | makespan | slowdown | wasted CPU | fenced heartbeats / commits | lost / double-committed / wrong |
|---|---:|---:|---:|---:|---:|
| none | 30.5 s | 1.00x | 0% | 0 / 0 | 0 / 0 / 0 |
| 12 kills (2 /worker/min) | 33.6 s | 1.10x | 1.5% | 0 / 0 | 0 / 0 / 0 |
| 31 kills (6 /worker/min) | 38.1 s | 1.25x | 5.6% | 1 / 0 | 0 / 0 / 0 |
| 76 kills (12 /worker/min) | 40.8 s | 1.34x | 10.6% | 0 / 0 | 0 / 0 / 0 |
| 33 pauses (6 /worker/min) | 41.5 s | 1.36x | 5.2% | 32 / 0 | 0 / 0 / 0 |
| 5% of commits delayed | 40.8 s | 1.34x | 5.0% | 0 / 18 | 0 / 0 / 0 |

What it shows:
- **Correctness held in every run**: across 119 kills, 33 pauses and 21 delayed commits, no task
  was lost, none committed twice, and every result recomputed correctly.
- **Fencing tokens did real work**: 32 frozen workers woke up and heartbeated a lease they no
  longer owned, and 18 delayed commits arrived after the task had been retried. All were rejected.
- **The cost of failures is detection time and redone work.** A dead worker sends nothing, so the
  coordinator only learns of it when the lease expires (~0.9 s on average with a 1 s TTL), and
  without checkpoints a killed task restarts from zero (10.6% of CPU wasted at the highest kill
  rate). M3 attacks both: checkpoints, and handing tasks back immediately on SIGTERM.
- Retried tasks go to the front of the queue, so a preempted task does not become the straggler
  that sets the makespan.

Caveat: makespans vary with whatever else the laptop is doing (the no-fault baseline was 43 s in an
earlier sweep), so compare slowdowns within one sweep rather than absolute times across sweeps.

## Run it

Requires Go 1.22+.

```bash
make test     # unit + HTTP end-to-end tests with the race detector
make bench    # M1 benchmarks, writes results/m1_scaling.md and results/m1_ceiling.md
make chaos    # M2 fault-injection sweep, writes results/m2.md
```

By hand:

```bash
make build
bin/coordinator -addr 127.0.0.1:7070 &
for i in 1 2 3 4; do bin/worker -coord http://127.0.0.1:7070 -id w$i & done
JOB=$(bin/spotrun submit -n 2000 -iters 100000)
bin/spotrun wait -job $JOB
bin/spotrun verify -job $JOB
bin/spotrun stats
```

## Layout

```
cmd/coordinator   coordinator HTTP server
cmd/worker        worker process (synthetic hash-chain task)
cmd/spotrun       client CLI: submit, status, wait, verify, stats
cmd/bench         multi-process benchmark (M1)
cmd/chaos         fault-injection sweep (M2)
internal/coord    leases, fencing tokens, retry backoff, attempt history, dead-letter list, HTTP API
internal/worker   lease loop, heartbeats, lost-lease handling, idempotent commit retry
internal/task     verifiable synthetic workload
internal/check    correctness checker over attempt histories
internal/cluster  runs coordinator/worker processes; SIGKILL / SIGSTOP fault injection
```
