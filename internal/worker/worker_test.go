package worker

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/samnevis/spotrun/internal/coord"
	"github.com/samnevis/spotrun/internal/task"
)

// End to end over real HTTP: several workers drain a job and every result checks out.
func TestWorkersCompleteJob(t *testing.T) {
	c := coord.New(coord.Config{LeaseTTL: time.Second})
	srv := httptest.NewServer(c.Handler())
	defer srv.Close()

	id, _ := c.Submit(coord.JobSpec{Tasks: task.Make(400, 500)})
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	workers := make([]*Worker, 4)
	for i := range workers {
		workers[i] = &Worker{ID: string(rune('a' + i)), Coord: srv.URL, Exec: task.Exec, Idle: 5 * time.Millisecond}
		wg.Add(1)
		go func(w *Worker) { defer wg.Done(); w.Run(ctx) }(workers[i])
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		s, _ := c.Job(id)
		if s.Finished {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("job did not finish: %+v", s)
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	wg.Wait()

	res, _ := c.Results(id)
	for _, r := range res {
		if r.State != coord.Done || r.Attempts != 1 || !task.Verify(r.Payload, r.Result) {
			t.Fatalf("bad task %+v", r)
		}
	}
	var total int64
	for _, w := range workers {
		total += w.Counts().Completed
	}
	if total != 400 {
		t.Fatalf("workers report %d completions, want 400", total)
	}
}

// A worker whose lease is taken away mid-task (its heartbeat is rejected) abandons the task without
// committing, and the retry on the next lease completes it.
func TestWorkerAbandonsLostLease(t *testing.T) {
	c := coord.New(coord.Config{LeaseTTL: 300 * time.Millisecond})
	srv := httptest.NewServer(c.Handler())
	defer srv.Close()
	id, _ := c.Submit(coord.JobSpec{Tasks: task.Make(1, 1)})

	var calls atomic.Int32
	abandoned := make(chan struct{})
	w := &Worker{ID: "w", Coord: srv.URL, Idle: 5 * time.Millisecond,
		Exec: func(ctx context.Context, p json.RawMessage) (json.RawMessage, error) {
			if calls.Add(1) == 1 {
				<-ctx.Done() // first attempt hangs until the worker learns its lease is gone
				close(abandoned)
				return nil, ctx.Err()
			}
			return json.Marshal("second attempt")
		}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Run(ctx)

	waitFor(t, func() bool { s, _ := c.Job(id); return s.Leased == 1 })
	// Tokens are handed out 1, 2, 3...; the worker holds the only lease granted so far.
	token := uint64(c.Stats().LeasesGranted)
	if err := c.Fail(id+"-t0", token, "taken away by test"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-abandoned:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not notice it lost the lease")
	}
	waitFor(t, func() bool { s, _ := c.Job(id); return s.Finished })
	res, _ := c.Results(id)
	if res[0].Attempts != 2 || string(res[0].Result) != `"second attempt"` {
		t.Fatalf("bad result %+v", res[0])
	}
	waitFor(t, func() bool { got := w.Counts(); return got.Abandoned == 1 && got.Completed == 1 })
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for condition")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
