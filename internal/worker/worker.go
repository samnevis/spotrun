// Package worker pulls leases from the coordinator, runs them while sending heartbeats, and
// commits the results. If a heartbeat is rejected (the lease expired and the task was handed to
// someone else) the worker abandons the task instead of committing.
package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/samnevis/spotrun/internal/coord"
)

// ExecFunc runs one task payload and returns its result.
type ExecFunc func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error)

type Worker struct {
	ID     string
	Coord  string // base URL, e.g. http://127.0.0.1:7070
	Exec   ExecFunc
	Idle   time.Duration // wait before asking again when nothing is pending
	Client *http.Client

	// Fault injection: with probability CommitDelayP, hold a finished result for CommitDelay
	// before sending it, like a commit message stuck in the network. Heartbeats have already
	// stopped, so a delay longer than the lease TTL makes the commit arrive stale.
	CommitDelayP float64
	CommitDelay  time.Duration

	completed, abandoned, failed atomic.Int64
}

var errStale = errors.New("lease is stale")

type Counts struct{ Completed, Abandoned, Failed int64 }

func (w *Worker) Counts() Counts {
	return Counts{w.completed.Load(), w.abandoned.Load(), w.failed.Load()}
}

// Run loops until ctx is done.
func (w *Worker) Run(ctx context.Context) error {
	if w.Client == nil {
		w.Client = &http.Client{Timeout: 10 * time.Second}
	}
	if w.Idle <= 0 {
		w.Idle = 20 * time.Millisecond
	}
	for ctx.Err() == nil {
		l, ok, err := w.lease(ctx)
		if err != nil || !ok {
			// Coordinator unreachable or no work: wait and ask again.
			select {
			case <-ctx.Done():
			case <-time.After(w.Idle):
			}
			continue
		}
		w.runOne(ctx, l)
	}
	return ctx.Err()
}

func (w *Worker) lease(ctx context.Context) (coord.Lease, bool, error) {
	var l coord.Lease
	code, err := w.post(ctx, "/lease", coord.LeaseRequest{Worker: w.ID}, &l)
	if err != nil {
		return l, false, err
	}
	return l, code == http.StatusOK, nil
}

func (w *Worker) runOne(ctx context.Context, l coord.Lease) {
	tctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var lost atomic.Bool
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		every := time.Duration(l.TTLMs) * time.Millisecond / 3
		if every <= 0 {
			every = 100 * time.Millisecond
		}
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-tctx.Done():
				return
			case <-t.C:
				_, err := w.post(tctx, "/heartbeat", coord.HeartbeatRequest{TaskID: l.TaskID, Token: l.Token}, nil)
				if errors.Is(err, errStale) {
					lost.Store(true)
					cancel()
					return
				}
				// Other errors (network blips) are ignored; the lease survives until its TTL.
			}
		}
	}()

	result, err := w.Exec(tctx, l.Payload)
	cancel()
	<-hbDone

	switch {
	case lost.Load():
		w.abandoned.Add(1)
	case ctx.Err() != nil:
		// Worker is shutting down; the lease will expire and the task will be retried.
	case err != nil:
		w.failed.Add(1)
		w.post(ctx, "/fail", coord.FailRequest{TaskID: l.TaskID, Token: l.Token, Reason: err.Error()}, nil)
	default:
		if w.CommitDelayP > 0 && rand.Float64() < w.CommitDelayP {
			select {
			case <-ctx.Done():
				return
			case <-time.After(w.CommitDelay):
			}
		}
		w.commit(ctx, l, result)
	}
}

// commit retries on network errors; the coordinator treats a repeated commit as a no-op.
func (w *Worker) commit(ctx context.Context, l coord.Lease, result json.RawMessage) {
	req := coord.CommitRequest{Worker: w.ID, TaskID: l.TaskID, Token: l.Token, Result: result}
	backoff := 50 * time.Millisecond
	for attempt := 0; attempt < 5; attempt++ {
		_, err := w.post(ctx, "/commit", req, nil)
		switch {
		case err == nil:
			w.completed.Add(1)
			return
		case errors.Is(err, errStale):
			w.abandoned.Add(1)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
			backoff *= 2
		}
	}
}

func (w *Worker) post(ctx context.Context, path string, body, out any) (int, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.Coord+path, bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := w.Client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusConflict:
		io.Copy(io.Discard, resp.Body)
		return resp.StatusCode, errStale
	case resp.StatusCode >= 300:
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return resp.StatusCode, fmt.Errorf("%s: %d %s", path, resp.StatusCode, bytes.TrimSpace(msg))
	}
	if out != nil && resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return resp.StatusCode, err
		}
	}
	io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}
