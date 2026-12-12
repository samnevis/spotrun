package coord

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"
)

// HeartbeatRequest, CommitRequest and FailRequest are the worker-facing request bodies.
type HeartbeatRequest struct {
	TaskID string `json:"task_id"`
	Token  uint64 `json:"token"`
}

type CommitRequest struct {
	Worker string          `json:"worker"`
	TaskID string          `json:"task_id"`
	Token  uint64          `json:"token"`
	Result json.RawMessage `json:"result"`
}

type FailRequest struct {
	TaskID string `json:"task_id"`
	Token  uint64 `json:"token"`
	Reason string `json:"reason"`
}

type LeaseRequest struct {
	Worker string `json:"worker"`
}

// Handler exposes the coordinator over HTTP/JSON.
//
//	POST /jobs               JobSpec -> {"job_id"}
//	GET  /jobs               all job statuses
//	GET  /jobs/{id}          JobStatus
//	GET  /jobs/{id}/results  []TaskResult
//	POST /lease              LeaseRequest -> 200 Lease | 204 nothing pending
//	POST /heartbeat          HeartbeatRequest -> 200 | 409 stale
//	POST /commit             CommitRequest -> 200 | 409 stale
//	POST /fail               FailRequest -> 200 | 409 stale
//	GET  /stats              Stats
func (c *Coordinator) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
		var spec JobSpec
		if !decode(w, r, &spec) {
			return
		}
		id, err := c.Submit(spec)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, map[string]string{"job_id": id})
	})
	mux.HandleFunc("GET /jobs", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, c.Jobs())
	})
	mux.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		s, err := c.Job(r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, s)
	})
	mux.HandleFunc("GET /jobs/{id}/results", func(w http.ResponseWriter, r *http.Request) {
		res, err := c.Results(r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, res)
	})
	mux.HandleFunc("POST /lease", func(w http.ResponseWriter, r *http.Request) {
		var req LeaseRequest
		if !decode(w, r, &req) {
			return
		}
		l, ok := c.Lease(req.Worker)
		if !ok {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		writeJSON(w, http.StatusOK, l)
	})
	mux.HandleFunc("POST /heartbeat", func(w http.ResponseWriter, r *http.Request) {
		var req HeartbeatRequest
		if !decode(w, r, &req) {
			return
		}
		writeResult(w, c.Heartbeat(req.TaskID, req.Token))
	})
	mux.HandleFunc("POST /commit", func(w http.ResponseWriter, r *http.Request) {
		var req CommitRequest
		if !decode(w, r, &req) {
			return
		}
		writeResult(w, c.Commit(req.Worker, req.TaskID, req.Token, req.Result))
	})
	mux.HandleFunc("POST /fail", func(w http.ResponseWriter, r *http.Request) {
		var req FailRequest
		if !decode(w, r, &req) {
			return
		}
		writeResult(w, c.Fail(req.TaskID, req.Token, req.Reason))
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, c.Stats())
	})
	return mux
}

// RunReaper requeues expired leases every interval until ctx is done. Lease also reaps, so this
// only matters when no worker is asking for work.
func (c *Coordinator) RunReaper(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.Reap()
		}
	}
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func writeResult(w http.ResponseWriter, err error) {
	if err != nil {
		writeErr(w, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func writeErr(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, ErrStaleLease):
		code = http.StatusConflict
	case errors.Is(err, ErrUnknownTask), errors.Is(err, ErrUnknownJob):
		code = http.StatusNotFound
	case errors.Is(err, ErrEmptyJob):
		code = http.StatusBadRequest
	}
	http.Error(w, err.Error(), code)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}
