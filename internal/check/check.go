// Package check is the correctness checker run after every experiment. It reads each task's final
// state and attempt history from the coordinator and verifies the scheduler's guarantees:
//
//   - no task lost: every task ends Done (Dead counts as a failure too, reported separately)
//   - exactly one committed attempt per task, never two
//   - the committed attempt holds the task's latest fencing token (no stale result won)
//   - every committed result is correct (recomputed independently)
package check

import (
	"encoding/json"
	"fmt"
	"runtime"
	"sync"

	"github.com/samnevis/spotrun/internal/coord"
)

type Report struct {
	Tasks           int      `json:"tasks"`
	Done            int      `json:"done"`
	Lost            int      `json:"lost"`             // not done and not dead-lettered
	Dead            int      `json:"dead"`             // dead-lettered after max attempts
	Wrong           int      `json:"wrong"`            // committed result fails verification
	DoubleCommitted int      `json:"double_committed"` // more than one accepted commit
	StaleWinner     int      `json:"stale_winner"`     // committed attempt is not the latest lease
	Attempts        int      `json:"attempts"`
	LateRejected    int      `json:"late_commits_rejected"`    // zombie commits stopped by the fencing token
	LateHeartbeats  int      `json:"late_heartbeats_rejected"` // zombie heartbeats stopped by the fencing token
	Violations      []string `json:"violations,omitempty"`     // first few, for debugging
}

func (r Report) OK() bool {
	return r.Lost == 0 && r.Dead == 0 && r.Wrong == 0 && r.DoubleCommitted == 0 && r.StaleWinner == 0 && r.Done == r.Tasks
}

func (r Report) String() string {
	verdict := "PASS"
	if !r.OK() {
		verdict = "FAIL"
	}
	return fmt.Sprintf("%s: %d/%d done, %d lost, %d dead, %d wrong, %d double-committed, %d stale winners, fenced %d late heartbeats and %d late commits",
		verdict, r.Done, r.Tasks, r.Lost, r.Dead, r.Wrong, r.DoubleCommitted, r.StaleWinner, r.LateHeartbeats, r.LateRejected)
}

// Check verifies results; verify recomputes a payload and compares it with the committed result.
func Check(results []coord.TaskResult, verify func(payload, result json.RawMessage) bool) Report {
	r := Report{Tasks: len(results)}
	correct := verifyAll(results, verify)
	bad := func(format string, a ...any) {
		if len(r.Violations) < 20 {
			r.Violations = append(r.Violations, fmt.Sprintf(format, a...))
		}
	}
	for i, t := range results {
		r.Attempts += len(t.History)
		committed := 0
		var committedToken, maxToken uint64
		for _, a := range t.History {
			maxToken = max(maxToken, a.Token)
			if a.Outcome == coord.OutcomeCommitted {
				committed++
				committedToken = a.Token
			}
			if a.LateCommitRejected {
				r.LateRejected++
			}
			if a.LateHeartbeatRejected {
				r.LateHeartbeats++
			}
		}
		switch t.State {
		case coord.Dead:
			r.Dead++
			bad("%s dead-lettered after %d attempts: %s", t.ID, t.Attempts, t.LastErr)
			continue
		case coord.Done:
			r.Done++
		default:
			r.Lost++
			bad("%s ended in state %s", t.ID, t.State)
			continue
		}
		if committed != 1 {
			r.DoubleCommitted++
			bad("%s has %d committed attempts", t.ID, committed)
		}
		if committedToken != maxToken {
			r.StaleWinner++
			bad("%s committed token %d but latest lease is %d", t.ID, committedToken, maxToken)
		}
		if !correct[i] {
			r.Wrong++
			bad("%s result does not verify", t.ID)
		}
	}
	return r
}

// verifyAll recomputes every committed result in parallel across all cores.
func verifyAll(results []coord.TaskResult, verify func(payload, result json.RawMessage) bool) []bool {
	ok := make([]bool, len(results))
	next := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < runtime.NumCPU(); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				if results[i].State == coord.Done {
					ok[i] = verify(results[i].Payload, results[i].Result)
				}
			}
		}()
	}
	for i := range results {
		next <- i
	}
	close(next)
	wg.Wait()
	return ok
}
