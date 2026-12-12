# spotrun: a fault-tolerant job scheduler for preemptible workers

Goal: run large batches of tasks on workers that can die at any moment (spot instances, preempted
VMs, `kill -9`) and still finish every task exactly once in effect: no task lost, no result
committed twice, and as little repeated work as possible.

A small version of AWS Batch or Slurm, built to answer one question with measurements: how much
does each fault-tolerance mechanism (leases, heartbeats, checkpoints, retries) cost and save when
workers keep dying?

The story for interviews: "At EarthDaily our ingestion ran on EC2 spot instances that kept getting
killed, so I made jobs restart from S3 checkpoints. This project is that idea built properly, with
the failure cases tested on purpose."

## Architecture

```
 client / CLI ──submit job──▶ coordinator ◀──heartbeat / lease / commit── worker 1
                                  │                                      worker 2
                                  ├─ write-ahead log (survives restart)  worker N
                                  └─ /metrics, /jobs                          │
                                                                    checkpoint store (dir or S3)
 chaos harness: kills workers at random, delays and drops messages, restarts the coordinator
```

**Coordinator**
- Accepts jobs (a job is a list of tasks with a priority and a max-attempts limit).
- Hands out tasks as leases: a worker owns a task until its lease expires. Heartbeats extend it.
- Every lease carries a fencing token (an attempt number that only goes up). A commit with an old
  token is rejected, so a worker that was presumed dead and comes back cannot overwrite the result
  of the retry. Execution is at-least-once; committed results are exactly once.
- Expired leases go back on the queue with backoff. Tasks that fail too many times go to a
  dead-letter list instead of retrying forever.
- Write-ahead log of every state change (job submitted, lease granted, commit), so a coordinator
  restart recovers all jobs and in-flight leases.
- Scheduling policies, switchable per run: `fifo`, `priority`, `fair_share` (across jobs).

**Worker**
- Pulls a lease, runs the task, sends heartbeats, writes checkpoints every K units of progress
  tagged with its fencing token, and commits the result.
- On start, a retried task resumes from its latest checkpoint instead of from zero.
- Graceful preemption: on SIGTERM (like a 2-minute spot notice), checkpoint immediately and
  release the lease so the task is picked up right away instead of waiting for expiry.

**Chaos harness**
- Kills workers with `kill -9` at a configurable rate (Poisson), optionally sends SIGTERM first.
- Delays, drops or duplicates messages between workers and coordinator.
- Restarts the coordinator mid-run.
- After every run, a checker verifies: every task committed exactly once, no commit from a stale
  fencing token accepted, and every committed result is correct.

**Workloads**
- Synthetic: tasks with a set amount of CPU work and checkpoint size, uniform or heavy-tailed.
- Realistic: a tile-processing job (split a large raster into tiles, process each, merge), like
  the EarthDaily ingestion pipeline.

**Metrics**
- Makespan (time to finish a job), throughput (tasks/s), wasted work (CPU seconds redone after a
  failure), recovery time after a worker or coordinator dies, lost tasks (must be 0), duplicate
  commits (must be 0).

## Language

Go: goroutines and `net/http` (or gRPC) fit a coordinator/worker system, it is common in infra
teams, and it reuses what was built in cuda-lm-serve (HTTP plumbing, load and metrics code).
Workers are separate processes so they can really be killed.

## Milestones

### M1: happy path
- Coordinator with in-memory state, FIFO queue, leases with expiry, heartbeats.
- Worker that pulls, runs a synthetic task, heartbeats and commits.
- CLI to submit a job and watch progress.
- Done when: 10,000 tasks across 8 local worker processes all complete, with a throughput number.

### M2: failures without checkpoints
- Chaos harness that kills workers at a set rate.
- Lease expiry and retry with backoff; fencing tokens; dead-letter list.
- Correctness checker run after every experiment.
- Done when: with workers killed at several rates, the checker reports 0 lost and 0 duplicate
  commits, and a table shows makespan and wasted work vs kill rate.

### M3: checkpoints and graceful preemption
- Checkpoint store (local directory first, S3-compatible later), resume from latest checkpoint.
- SIGTERM handling: checkpoint and release the lease early.
- Done when: a plot of wasted work and makespan vs kill rate for: no checkpoints, checkpoints,
  checkpoints + graceful preemption. Also checkpoint interval vs overhead (too frequent costs I/O,
  too rare wastes work).

### M4: coordinator durability
- Write-ahead log and recovery on restart; workers reconnect and keep their leases.
- Done when: killing the coordinator mid-run loses no tasks, and recovery time is measured.

### M5: scheduling
- `priority` and `fair_share` policies; a skewed multi-job workload.
- Done when: per-job completion times compared across policies.

### M6 (optional): real cloud run
- 10-20 real spot instances for an hour (budget about $10), with real preemptions, running the
  tile workload. Compare against the local chaos results.

### M7 (optional): no single point of failure
- Replicate the coordinator's log with Raft (or an existing library such as etcd's raft), so the
  coordinator itself can fail over.

## Resume bullets to aim for (fill in with measured numbers only)
- Built a fault-tolerant job scheduler in Go with leases, heartbeats, fencing tokens and
  checkpointed retries, for workers that can be killed at any time
- Ran [N]k tasks on [M] workers while killing [K]% per minute: 0 lost tasks and 0 duplicate
  commits, verified by a correctness checker after every run
- Checkpointing and graceful preemption cut wasted work [X]% and makespan [Y]% at a [K]%/min kill rate
- Write-ahead log lets the coordinator restart mid-run with no lost tasks, recovering in [Z] ms
