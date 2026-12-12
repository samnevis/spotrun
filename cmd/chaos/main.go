// Command chaos runs the M2 experiment: a real local cluster (1 coordinator + N worker processes)
// processes a job while workers are SIGKILLed or SIGSTOPped at random (Poisson arrivals). Killed
// workers are replaced after a delay, like a spot fleet refilling. After every run the correctness
// checker reads every task's attempt history, and the run is scored on makespan, wasted CPU and
// recovery time.
//
// Writes results/m2.md and results/m2.json.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/samnevis/spotrun/internal/check"
	"github.com/samnevis/spotrun/internal/cluster"
	"github.com/samnevis/spotrun/internal/coord"
	"github.com/samnevis/spotrun/internal/task"
)

type scenario struct {
	KillRate     float64 `json:"kills_per_worker_min"`
	PauseRate    float64 `json:"pauses_per_worker_min"`
	CommitDelayP float64 `json:"commit_delay_p"`
}

func (s scenario) String() string {
	switch {
	case s.KillRate > 0:
		return fmt.Sprintf("kill %g/worker/min", s.KillRate)
	case s.PauseRate > 0:
		return fmt.Sprintf("pause %g/worker/min", s.PauseRate)
	case s.CommitDelayP > 0:
		return fmt.Sprintf("delay %g%% of commits", 100*s.CommitDelayP)
	}
	return "no faults"
}

type outcome struct {
	scenario
	Kills         int          `json:"kills"`
	Pauses        int          `json:"pauses"`
	MakespanS     float64      `json:"makespan_s"`
	Slowdown      float64      `json:"slowdown"`
	LeasesExpired int64        `json:"leases_expired"`
	TasksRetried  int          `json:"tasks_retried"`
	UsefulCPUS    float64      `json:"useful_cpu_s"`
	WastedCPUS    float64      `json:"wasted_cpu_s"`
	WastePct      float64      `json:"waste_pct"`
	MeanDetectS   float64      `json:"mean_detect_s"`
	MeanRecoveryS float64      `json:"mean_recovery_s"`
	Check         check.Report `json:"check"`
}

func main() {
	bin := flag.String("bin", "bin", "directory with coordinator and worker binaries")
	out := flag.String("out", "results", "output directory")
	name := flag.String("name", "m2", "output file name")
	nWorkers := flag.Int("workers", 8, "worker fleet size (kept constant by respawning)")
	nTasks := flag.Int("tasks", 400, "tasks per job")
	iters := flag.Int("iters", 10_000_000, "hashes per task (~0.45 s at 10M)")
	ttl := flag.Duration("lease-ttl", time.Second, "lease TTL")
	backoff := flag.Duration("retry-backoff", 50*time.Millisecond, "base retry backoff")
	maxAttempts := flag.Int("max-attempts", 50, "attempts per task before dead-lettering")
	killRates := flag.String("kill-rates", "0,2,6,12", "kills per worker per minute, one run each (pause rate 0)")
	pauseRates := flag.String("pause-rates", "6", "pauses per worker per minute, one run each (kill rate 0)")
	delayPs := flag.String("commit-delay-ps", "0.05", "fraction of commits held back past the lease TTL, one run each")
	commitDelay := flag.Duration("commit-delay", 2*time.Second, "how long a held-back commit is delayed")
	pauseDur := flag.Duration("pause", 2*time.Second, "how long a paused worker stays frozen (should exceed the lease TTL)")
	respawn := flag.Duration("respawn", 500*time.Millisecond, "delay before a killed worker is replaced")
	seed := flag.Uint64("seed", 1, "random seed for the fault schedule")
	flag.Parse()

	var scenarios []scenario
	for _, k := range parseFloats(*killRates) {
		scenarios = append(scenarios, scenario{KillRate: k})
	}
	for _, p := range parseFloats(*pauseRates) {
		if p > 0 {
			scenarios = append(scenarios, scenario{PauseRate: p})
		}
	}

	for _, p := range parseFloats(*delayPs) {
		if p > 0 {
			scenarios = append(scenarios, scenario{CommitDelayP: p})
		}
	}

	cost := calibrate(*iters)
	log.Printf("per-task cost on one core: %.0f ms", cost*1000)

	var results []outcome
	var baseline float64
	for i, sc := range scenarios {
		logDir := filepath.Join(*out, "logs", fmt.Sprintf("%s-k%g-p%g-d%g", *name, sc.KillRate, sc.PauseRate, sc.CommitDelayP))
		o, err := runScenario(sc, *bin, logDir, *nWorkers, *nTasks, *iters, *ttl, *backoff, *maxAttempts,
			*pauseDur, *respawn, *commitDelay, rand.New(rand.NewPCG(*seed, uint64(i))), cost)
		if err != nil {
			log.Fatalf("%+v: %v", sc, err)
		}
		if sc == (scenario{}) {
			baseline = o.MakespanS
		}
		if baseline > 0 {
			o.Slowdown = o.MakespanS / baseline
		}
		log.Printf("%s: %d kills, %d pauses, %.1fs, wasted %.1f CPU-s, %s",
			sc, o.Kills, o.Pauses, o.MakespanS, o.WastedCPUS, o.Check)
		for _, v := range o.Check.Violations {
			log.Printf("  violation: %s", v)
		}
		results = append(results, o)
	}
	write(*out, *name, results, cost, *nWorkers, *nTasks, *ttl, *backoff, *pauseDur, *respawn, *commitDelay, *seed)
	for _, r := range results {
		if !r.Check.OK() {
			os.Exit(1)
		}
	}
}

func runScenario(sc scenario, bin, logDir string, nWorkers, nTasks, iters int, ttl, backoff time.Duration,
	maxAttempts int, pauseDur, respawn, commitDelay time.Duration, rng *rand.Rand, cost float64) (outcome, error) {
	cl, err := cluster.Start(bin, logDir, "-lease-ttl", ttl.String(), "-retry-backoff", backoff.String(),
		"-max-attempts", strconv.Itoa(maxAttempts))
	if err != nil {
		return outcome{}, err
	}
	defer cl.Close()
	if sc.CommitDelayP > 0 {
		cl.WorkerFlags = []string{"-commit-delay-p", strconv.FormatFloat(sc.CommitDelayP, 'g', -1, 64),
			"-commit-delay", commitDelay.String()}
	}
	for i := 0; i < nWorkers; i++ {
		if _, err := cl.AddWorker(); err != nil {
			return outcome{}, err
		}
	}
	time.Sleep(300 * time.Millisecond)

	var sub struct {
		JobID string `json:"job_id"`
	}
	if err := cl.Post("/jobs", coord.JobSpec{Tasks: task.Make(nTasks, iters)}, &sub); err != nil {
		return outcome{}, err
	}

	ctx, stop := context.WithCancel(context.Background())
	faults := make(chan [2]int, 1)
	go func() { faults <- injectFaults(ctx, cl, rng, sc, nWorkers, pauseDur, respawn) }()

	var st coord.JobStatus
	deadline := time.Now().Add(15 * time.Minute)
	for {
		if err := cl.Get("/jobs/"+sub.JobID, &st); err != nil {
			stop()
			return outcome{}, err
		}
		if st.Finished || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	stop()
	f := <-faults

	var res []coord.TaskResult
	if err := cl.Get("/jobs/"+sub.JobID+"/results", &res); err != nil {
		return outcome{}, err
	}
	var stats coord.Stats
	if err := cl.Get("/stats", &stats); err != nil {
		return outcome{}, err
	}
	o := outcome{scenario: sc, Kills: f[0], Pauses: f[1], MakespanS: st.MakespanMs / 1000,
		LeasesExpired: stats.LeasesExpired, Check: check.Check(res, task.Verify)}
	o.UsefulCPUS = float64(o.Check.Done) * cost
	o.WastedCPUS, o.MeanDetectS, o.MeanRecoveryS, o.TasksRetried = waste(res, cl.Events(), cost)
	if o.UsefulCPUS+o.WastedCPUS > 0 {
		o.WastePct = 100 * o.WastedCPUS / (o.UsefulCPUS + o.WastedCPUS)
	}
	if !st.Finished {
		log.Printf("warning: job did not finish before the deadline: %+v", st)
	}
	return o, nil
}

// injectFaults fires Poisson-distributed faults across the fleet until ctx is done.
func injectFaults(ctx context.Context, cl *cluster.Cluster, rng *rand.Rand, sc scenario, n int,
	pauseDur, respawn time.Duration) [2]int {
	ratePerSec := (sc.KillRate + sc.PauseRate) * float64(n) / 60
	kills, pauses := 0, 0
	if ratePerSec == 0 {
		<-ctx.Done()
		return [2]int{}
	}
	for {
		wait := time.Duration(rng.ExpFloat64() / ratePerSec * float64(time.Second))
		select {
		case <-ctx.Done():
			return [2]int{kills, pauses}
		case <-time.After(wait):
		}
		live := cl.Live()
		if len(live) == 0 {
			continue
		}
		id := live[rng.IntN(len(live))]
		if rng.Float64()*(sc.KillRate+sc.PauseRate) < sc.KillRate {
			if cl.Kill(id) == nil {
				kills++
				time.AfterFunc(respawn, func() { cl.AddWorker() })
			}
		} else if cl.Pause(id, pauseDur) == nil {
			pauses++
		}
	}
}

// waste attributes CPU time to attempts that did not commit: from lease start to the fault if a
// fault cut the attempt short, otherwise to the attempt's end, capped at one task's CPU cost (a
// delayed commit sits idle after finishing). Detection is from the fault to the coordinator
// expiring the lease; recovery is from the fault to the task's next attempt starting.
func waste(res []coord.TaskResult, events []cluster.Event, cost float64) (wastedS, meanDetectS, meanRecoveryS float64, retried int) {
	faults := map[string][]cluster.Event{}
	for _, e := range events {
		if e.Kind == "kill" || e.Kind == "pause" {
			faults[e.Worker] = append(faults[e.Worker], e)
		}
	}
	var recSum, detSum float64
	var recN, detN int
	for _, t := range res {
		if len(t.History) > 1 {
			retried++
		}
		for i, a := range t.History {
			if a.Outcome == coord.OutcomeCommitted || a.Outcome == coord.OutcomeRunning {
				continue
			}
			end := a.End
			for _, e := range faults[a.Worker] {
				if !e.T.Before(a.Start) && e.T.Before(a.End) {
					end = e.T
					detSum += a.End.Sub(e.T).Seconds()
					detN++
					break
				}
			}
			wastedS += min(max(0, end.Sub(a.Start).Seconds()), cost)
			if i+1 < len(t.History) {
				recSum += t.History[i+1].Start.Sub(end).Seconds()
				recN++
			}
		}
	}
	if recN > 0 {
		meanRecoveryS = recSum / float64(recN)
	}
	if detN > 0 {
		meanDetectS = detSum / float64(detN)
	}
	return wastedS, meanDetectS, meanRecoveryS, retried
}

func write(out, name string, rs []outcome, cost float64, n, tasks int, ttl, backoff, pauseDur, respawn, commitDelay time.Duration, seed uint64) {
	b, _ := json.MarshalIndent(rs, "", "  ")
	os.WriteFile(filepath.Join(out, name+".json"), b, 0o644)

	var sb strings.Builder
	fmt.Fprintf(&sb, "# M2: failures without checkpoints\n\n")
	fmt.Fprintf(&sb, "Generated %s by `make chaos` on %s/%s with %d logical CPUs, fault seed %d.\n\n",
		time.Now().Format("2006-01-02 15:04"), runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), seed)
	fmt.Fprintf(&sb, "Setup: 1 coordinator + %d worker processes on localhost. Job of %d tasks, each %.0f ms of CPU on one core. ", n, tasks, cost*1000)
	fmt.Fprintf(&sb, "Lease TTL %s, retry backoff %s doubling per attempt.\n\n", ttl, backoff)
	fmt.Fprintf(&sb, "Faults arrive as a Poisson process across the fleet:\n")
	fmt.Fprintf(&sb, "- **kill**: SIGKILL, no warning (spot reclaim). A replacement worker starts %s later.\n", respawn)
	fmt.Fprintf(&sb, "- **pause**: SIGSTOP for %s, then SIGCONT (GC pause or network partition). The lease expires while the worker is frozen; when it wakes up it still thinks it owns the task.\n", pauseDur)
	fmt.Fprintf(&sb, "- **delayed commit**: a worker finishes a task but its commit is held for %s (longer than the lease TTL), like a message stuck in the network. The task is retried elsewhere, then the old commit arrives.\n\n", commitDelay)
	fmt.Fprintf(&sb, "| faults | kills | pauses | makespan (s) | slowdown | leases expired | tasks retried | wasted CPU (s) | waste | mean detection (s) | mean recovery (s) | fenced heartbeats | fenced commits | lost | double-committed | wrong | checker |\n")
	fmt.Fprintf(&sb, "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|:---:|\n")
	for _, r := range rs {
		verdict := "PASS"
		if !r.Check.OK() {
			verdict = "FAIL"
		}
		fmt.Fprintf(&sb, "| %s | %d | %d | %.1f | %.2fx | %d | %d | %.1f | %.1f%% | %.2f | %.2f | %d | %d | %d | %d | %d | %s |\n",
			r.scenario, r.Kills, r.Pauses, r.MakespanS, r.Slowdown, r.LeasesExpired, r.TasksRetried,
			r.WastedCPUS, r.WastePct, r.MeanDetectS, r.MeanRecoveryS, r.Check.LateHeartbeats, r.Check.LateRejected,
			r.Check.Lost+r.Check.Dead, r.Check.DoubleCommitted, r.Check.Wrong, verdict)
	}
	fmt.Fprintf(&sb, "\nHow to read it:\n")
	fmt.Fprintf(&sb, "- **checker** reads every task's attempt history: PASS means every task finished, exactly one attempt per task committed, the committed attempt held the latest fencing token, and every result recomputes correctly.\n")
	fmt.Fprintf(&sb, "- **fenced heartbeats / commits**: a worker that lost its lease (frozen, or its commit delayed) came back and heartbeated or tried to commit after the task had been given to someone else; the fencing token rejected it. Fenced commits are the case that would otherwise overwrite a newer result.\n")
	fmt.Fprintf(&sb, "- **wasted CPU**: work done by attempts that never committed (lease start to the fault, at most one task's CPU cost). Without checkpoints, a killed task restarts from zero; M3 adds checkpoints to cut this.\n")
	fmt.Fprintf(&sb, "- **mean detection**: from a kill or pause to the coordinator expiring that lease. A dead worker sends nothing, so the coordinator only finds out when the lease TTL runs out; M3's graceful preemption hands tasks back immediately on SIGTERM.\n")
	fmt.Fprintf(&sb, "- **mean recovery**: from the fault to the task's next attempt starting (detection + backoff + waiting for a free worker). Retried tasks go to the front of the queue.\n")
	os.WriteFile(filepath.Join(out, name+".md"), []byte(sb.String()), 0o644)
	fmt.Print(sb.String())
}

func calibrate(iters int) float64 {
	p := task.Payload{Iters: iters}
	start := time.Now()
	for i := 0; i < 3; i++ {
		p.Seed = uint64(i)
		task.Run(context.Background(), p)
	}
	return time.Since(start).Seconds() / 3
}

func parseFloats(s string) []float64 {
	var out []float64
	for _, f := range strings.Split(s, ",") {
		if f = strings.TrimSpace(f); f == "" {
			continue
		}
		v, err := strconv.ParseFloat(f, 64)
		if err != nil || v < 0 {
			log.Fatalf("bad rate %q", f)
		}
		out = append(out, v)
	}
	return out
}
