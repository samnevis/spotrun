// Command bench runs the M1 benchmark with real processes: it starts bin/coordinator and N
// bin/worker processes on localhost, submits a job of synthetic tasks, waits for it to finish,
// recomputes every result, and writes results/m1.md and results/m1.json.
//
// It sweeps the worker count to show scaling against the ideal (workers / per-task cost).
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/samnevis/spotrun/internal/coord"
	"github.com/samnevis/spotrun/internal/task"
)

type run struct {
	Workers       int     `json:"workers"`
	Tasks         int     `json:"tasks"`
	MakespanS     float64 `json:"makespan_s"`
	Throughput    float64 `json:"tasks_per_s"`
	IdealTput     float64 `json:"ideal_tasks_per_s"`
	Efficiency    float64 `json:"efficiency"`
	Verified      int     `json:"verified"`
	Wrong         int     `json:"wrong"`
	Lost          int     `json:"lost"`
	Retried       int     `json:"retried"`
	LeasesGranted int64   `json:"leases_granted"`
	LeasesExpired int64   `json:"leases_expired"`
	MinPerWorker  int64   `json:"min_tasks_per_worker"`
	MaxPerWorker  int64   `json:"max_tasks_per_worker"`
}

func main() {
	bin := flag.String("bin", "bin", "directory with coordinator and worker binaries")
	out := flag.String("out", "results", "output directory")
	nTasks := flag.Int("tasks", 10000, "tasks per job")
	iters := flag.Int("iters", 20000, "hashes per task")
	workerList := flag.String("workers", "1,2,4,8", "worker counts to sweep")
	ttl := flag.Duration("lease-ttl", 2*time.Second, "lease TTL")
	name := flag.String("name", "m1", "output file name (writes <name>.md and <name>.json)")
	title := flag.String("title", "M1: happy path (no failures)", "report title")
	flag.Parse()

	counts := parseInts(*workerList)
	os.MkdirAll(filepath.Join(*out, "logs"), 0o755)

	cost := calibrate(*iters)
	log.Printf("per-task cost on one core: %.2f ms (%d hashes)", cost*1000, *iters)

	var runs []run
	for _, n := range counts {
		r, err := runOnce(*bin, *out, n, *nTasks, *iters, *ttl, cost)
		if err != nil {
			log.Fatalf("workers=%d: %v", n, err)
		}
		log.Printf("workers=%d: %.2fs, %.0f tasks/s (%.0f%% of ideal), verified %d/%d, lost %d",
			n, r.MakespanS, r.Throughput, 100*r.Efficiency, r.Verified, r.Tasks, r.Lost)
		runs = append(runs, r)
	}
	writeResults(*out, *name, *title, runs, cost, *iters, *ttl)
}

// calibrate measures one task's cost on a single core, in seconds.
func calibrate(iters int) float64 {
	p := task.Payload{Iters: iters}
	task.Run(context.Background(), p) // warm up
	const n = 50
	start := time.Now()
	for i := 0; i < n; i++ {
		p.Seed = uint64(i)
		task.Run(context.Background(), p)
	}
	return time.Since(start).Seconds() / n
}

func runOnce(bin, out string, workers, nTasks, iters int, ttl time.Duration, cost float64) (run, error) {
	port, err := freePort()
	if err != nil {
		return run{}, err
	}
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	url := "http://" + addr
	var procs []*exec.Cmd
	defer func() {
		for _, p := range procs {
			p.Process.Kill()
			p.Wait()
		}
	}()
	start := func(label, name string, args ...string) error {
		logf, err := os.Create(filepath.Join(out, "logs", fmt.Sprintf("n%d-%s.log", workers, label)))
		if err != nil {
			return err
		}
		cmd := exec.Command(filepath.Join(bin, name), args...)
		cmd.Stdout, cmd.Stderr = logf, logf
		if err := cmd.Start(); err != nil {
			return err
		}
		procs = append(procs, cmd)
		return nil
	}
	if err := start("coordinator", "coordinator", "-addr", addr, "-lease-ttl", ttl.String()); err != nil {
		return run{}, err
	}
	if err := waitUp(url); err != nil {
		return run{}, err
	}
	for i := 0; i < workers; i++ {
		if err := start(fmt.Sprintf("w%02d", i), "worker", "-coord", url, "-id", fmt.Sprintf("w%02d", i)); err != nil {
			return run{}, err
		}
	}
	time.Sleep(300 * time.Millisecond) // let workers connect so the clock measures work, not process startup

	var sub struct {
		JobID string `json:"job_id"`
	}
	if err := post(url+"/jobs", coord.JobSpec{Tasks: task.Make(nTasks, iters)}, &sub); err != nil {
		return run{}, err
	}
	var st coord.JobStatus
	deadline := time.Now().Add(10 * time.Minute)
	for {
		if err := get(url+"/jobs/"+sub.JobID, &st); err != nil {
			return run{}, err
		}
		if st.Finished {
			break
		}
		if time.Now().After(deadline) {
			return run{}, fmt.Errorf("job not finished: %+v", st)
		}
		time.Sleep(20 * time.Millisecond)
	}

	var res []coord.TaskResult
	if err := get(url+"/jobs/"+sub.JobID+"/results", &res); err != nil {
		return run{}, err
	}
	var stats coord.Stats
	if err := get(url+"/stats", &stats); err != nil {
		return run{}, err
	}

	r := run{Workers: workers, Tasks: nTasks, MakespanS: st.MakespanMs / 1000,
		LeasesGranted: stats.LeasesGranted, LeasesExpired: stats.LeasesExpired}
	for _, t := range res {
		switch {
		case t.State != coord.Done:
			r.Lost++
		case task.Verify(t.Payload, t.Result):
			r.Verified++
		default:
			r.Wrong++
		}
		if t.Attempts > 1 {
			r.Retried++
		}
	}
	r.Throughput = float64(nTasks) / r.MakespanS
	r.IdealTput = float64(workers) / cost
	r.Efficiency = r.Throughput / r.IdealTput
	r.MinPerWorker, r.MaxPerWorker = math.MaxInt64, 0
	for _, v := range stats.CommitsByWorker {
		r.MinPerWorker = min(r.MinPerWorker, v)
		r.MaxPerWorker = max(r.MaxPerWorker, v)
	}
	if len(stats.CommitsByWorker) < workers {
		r.MinPerWorker = 0
	}
	return r, nil
}

func writeResults(out, name, title string, runs []run, cost float64, iters int, ttl time.Duration) {
	b, _ := json.MarshalIndent(runs, "", "  ")
	os.WriteFile(filepath.Join(out, name+".json"), b, 0o644)

	var sb strings.Builder
	fmt.Fprintf(&sb, "# %s\n\n", title)
	fmt.Fprintf(&sb, "Generated %s by `make bench` on %s/%s with %d logical CPUs.\n",
		time.Now().Format("2006-01-02 15:04"), runtime.GOOS, runtime.GOARCH, runtime.NumCPU())
	fmt.Fprintf(&sb, "Real processes on localhost: 1 coordinator + N worker processes talking HTTP/JSON.\n")
	fmt.Fprintf(&sb, "Each task is a chain of %d SHA-256 hashes, %.2f ms on one core. Lease TTL %s.\n", iters, cost*1000, ttl)
	fmt.Fprintf(&sb, "Ideal throughput = workers / per-task cost (perfect scaling, zero coordination cost).\n")
	fmt.Fprintf(&sb, "Every committed result is recomputed and checked after the run.\n\n")
	fmt.Fprintf(&sb, "| workers | tasks | makespan (s) | tasks/s | ideal tasks/s | efficiency | verified | wrong | lost | retried | tasks per worker (min-max) |\n")
	fmt.Fprintf(&sb, "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	sort.Slice(runs, func(i, j int) bool { return runs[i].Workers < runs[j].Workers })
	for _, r := range runs {
		ideal, eff := fmt.Sprintf("%.0f", r.IdealTput), fmt.Sprintf("%.0f%%", 100*r.Efficiency)
		if cost < 1e-5 { // empty tasks: "ideal" is meaningless, the run measures overhead only
			ideal, eff = "n/a", "n/a"
		}
		fmt.Fprintf(&sb, "| %d | %d | %.2f | %.0f | %s | %s | %d | %d | %d | %d | %d-%d |\n",
			r.Workers, r.Tasks, r.MakespanS, r.Throughput, ideal, eff,
			r.Verified, r.Wrong, r.Lost, r.Retried, r.MinPerWorker, r.MaxPerWorker)
	}
	fmt.Fprintf(&sb, "\nNotes:\n")
	fmt.Fprintf(&sb, "- Ideal throughput assumes every core is as fast as the one used for calibration. This machine has 4 performance and 6 efficiency cores, so with more than 4 workers some run on slower cores and efficiency drops for that reason too.\n")
	fmt.Fprintf(&sb, "- No failures are injected in M1, so lost, wrong and retried must all be 0.\n")
	os.WriteFile(filepath.Join(out, name+".md"), []byte(sb.String()), 0o644)
	fmt.Print(sb.String())
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func waitUp(url string) error {
	for i := 0; i < 100; i++ {
		if resp, err := http.Get(url + "/stats"); err == nil {
			resp.Body.Close()
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("coordinator at %s did not come up", url)
}

func post(url string, body, out any) error {
	b, _ := json.Marshal(body)
	resp, err := http.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("POST %s: %s", url, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func get(url string, out any) error {
	resp, err := http.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func parseInts(s string) []int {
	var out []int
	for _, f := range strings.Split(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil || n <= 0 {
			log.Fatalf("bad worker count %q", f)
		}
		out = append(out, n)
	}
	return out
}
