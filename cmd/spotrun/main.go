// Command spotrun is the client CLI.
//
//	spotrun submit -n 10000 -iters 20000   submit a synthetic job, print its id
//	spotrun status -job j1                 print job status
//	spotrun wait   -job j1                 show progress until the job finishes
//	spotrun verify -job j1                 recompute every committed result
//	spotrun stats                          coordinator counters
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/samnevis/spotrun/internal/coord"
	"github.com/samnevis/spotrun/internal/task"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	cmd, args := os.Args[1], os.Args[2:]
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	coordURL := fs.String("coord", "http://127.0.0.1:7070", "coordinator base URL")
	jobID := fs.String("job", "", "job id")
	n := fs.Int("n", 1000, "tasks to submit")
	iters := fs.Int("iters", 20000, "hashes per task (~5 ms at 20000)")
	maxAttempts := fs.Int("max-attempts", 0, "attempts per task (0 = coordinator default)")
	fs.Parse(args)

	switch cmd {
	case "submit":
		var out struct {
			JobID string `json:"job_id"`
		}
		must(postJSON(*coordURL+"/jobs", coord.JobSpec{Tasks: task.Make(*n, *iters), MaxAttempts: *maxAttempts}, &out))
		fmt.Println(out.JobID)
	case "status":
		var s coord.JobStatus
		must(getJSON(*coordURL+"/jobs/"+*jobID, &s))
		printJSON(s)
	case "wait":
		for {
			var s coord.JobStatus
			must(getJSON(*coordURL+"/jobs/"+*jobID, &s))
			fmt.Printf("\r%s: %d/%d done, %d leased, %d pending, %d dead   ", s.ID, s.Done, s.Total, s.Leased, s.Pending, s.Dead)
			if s.Finished {
				fmt.Printf("\nfinished in %.2fs (%.0f tasks/s)\n", s.MakespanMs/1000, float64(s.Total)/(s.MakespanMs/1000))
				return
			}
			time.Sleep(200 * time.Millisecond)
		}
	case "verify":
		var res []coord.TaskResult
		must(getJSON(*coordURL+"/jobs/"+*jobID+"/results", &res))
		bad, notDone := 0, 0
		for _, r := range res {
			if r.State != coord.Done {
				notDone++
			} else if !task.Verify(r.Payload, r.Result) {
				bad++
			}
		}
		fmt.Printf("%d tasks: %d verified, %d wrong, %d not done\n", len(res), len(res)-bad-notDone, bad, notDone)
		if bad+notDone > 0 {
			os.Exit(1)
		}
	case "stats":
		var s coord.Stats
		must(getJSON(*coordURL+"/stats", &s))
		printJSON(s)
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: spotrun submit|status|wait|verify|stats [-coord URL] [-job ID] [-n N] [-iters N]")
	os.Exit(2)
}

func postJSON(url string, body, out any) error {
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

func getJSON(url string, out any) error {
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

func printJSON(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
