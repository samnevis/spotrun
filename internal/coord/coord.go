// Package coord is the spotrun coordinator: it owns every job and task, hands tasks to workers as
// time-limited leases, and accepts results only from the current lease holder.
//
// Correctness rules:
//   - A task is leased to at most one worker at a time. A lease lasts LeaseTTL and is extended by
//     heartbeats. When it expires the task goes back on the queue (or to the dead-letter list once
//     it has used MaxAttempts).
//   - Every lease gets a fencing token from a counter that only goes up. Heartbeats and commits must
//     carry the token of the current lease; anything older is rejected with ErrStaleLease. So a
//     worker that was presumed dead and comes back can never overwrite the retry's result.
//   - Execution is at-least-once (a task may run twice if a lease expires), but exactly one result
//     is committed per task.
package coord

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"
)

type State string

const (
	Pending State = "pending"
	Leased  State = "leased"
	Done    State = "done"
	Dead    State = "dead" // used up its attempts; kept on the dead-letter list
)

var (
	ErrUnknownTask = errors.New("unknown task")
	ErrUnknownJob  = errors.New("unknown job")
	ErrStaleLease  = errors.New("stale lease: task expired or was reassigned")
	ErrEmptyJob    = errors.New("job has no tasks")
)

type Config struct {
	LeaseTTL     time.Duration    // how long a lease lasts without a heartbeat
	MaxAttempts  int              // default attempts per task before it is dead-lettered
	RetryBackoff time.Duration    // delay before a retried task can be leased again, doubled per attempt; 0 = none
	MaxBackoff   time.Duration    // cap on RetryBackoff growth (default 2s)
	Now          func() time.Time // clock; tests inject a fake one
}

// Attempt is one lease of a task. The history of attempts is what the correctness checker reads.
type Attempt struct {
	Token   uint64    `json:"token"`
	Worker  string    `json:"worker"`
	Start   time.Time `json:"start"`
	End     time.Time `json:"end"`     // zero while running
	Outcome string    `json:"outcome"` // running, committed, expired, failed
	// LateCommitRejected is set when this attempt tried to commit after it lost its lease and
	// the fencing token stopped it.
	LateCommitRejected bool `json:"late_commit_rejected,omitempty"`
	// LateHeartbeatRejected is set when this attempt heartbeated after losing its lease.
	LateHeartbeatRejected bool `json:"late_heartbeat_rejected,omitempty"`
}

const (
	OutcomeRunning   = "running"
	OutcomeCommitted = "committed"
	OutcomeExpired   = "expired"
	OutcomeFailed    = "failed"
)

// JobSpec is what a client submits: opaque task payloads plus a retry limit.
type JobSpec struct {
	Tasks       []json.RawMessage `json:"tasks"`
	MaxAttempts int               `json:"max_attempts,omitempty"`
}

// Lease is what a worker receives: one task it owns until TTL passes without a heartbeat.
type Lease struct {
	TaskID  string          `json:"task_id"`
	JobID   string          `json:"job_id"`
	Token   uint64          `json:"token"`
	Attempt int             `json:"attempt"`
	Payload json.RawMessage `json:"payload"`
	TTLMs   int64           `json:"ttl_ms"`
}

type task struct {
	id, jobID string
	payload   json.RawMessage
	state     State
	attempts  int
	token     uint64 // token of the latest lease; only that lease may commit
	worker    string
	expires   time.Time
	result    json.RawMessage
	lastErr   string
	notBefore time.Time // backoff: not leasable before this
	history   []Attempt
}

type job struct {
	id          string
	tasks       []*task
	maxAttempts int
	counts      map[State]int
	submitted   time.Time
	finished    time.Time
}

type Coordinator struct {
	cfg Config

	mu        sync.Mutex
	tasks     map[string]*task
	jobs      map[string]*job
	jobOrder  []string
	counts    map[State]int
	nextJob   int
	nextToken uint64
	queue     []*task // FIFO; entries before head are consumed
	head      int
	delayed   []*task // retried tasks waiting out their backoff
	retries   []*task // retried tasks ready to run; served before the main queue
	leased    map[*task]struct{}
	st        counters
}

type counters struct {
	leasesGranted, leasesExpired, failures  int64
	commits, staleCommits, duplicateCommits int64
	staleHeartbeats                         int64
	deadLettered                            int64
	commitsByWorker                         map[string]int64
}

func New(cfg Config) *Coordinator {
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 2 * time.Second
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 5
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 2 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Coordinator{
		cfg:    cfg,
		tasks:  map[string]*task{},
		jobs:   map[string]*job{},
		counts: map[State]int{},
		leased: map[*task]struct{}{},
		st:     counters{commitsByWorker: map[string]int64{}},
	}
}

func (c *Coordinator) LeaseTTL() time.Duration { return c.cfg.LeaseTTL }

// Submit adds a job and queues all of its tasks.
func (c *Coordinator) Submit(spec JobSpec) (string, error) {
	if len(spec.Tasks) == 0 {
		return "", ErrEmptyJob
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextJob++
	j := &job{
		id:          fmt.Sprintf("j%d", c.nextJob),
		maxAttempts: spec.MaxAttempts,
		counts:      map[State]int{},
		submitted:   c.cfg.Now(),
	}
	if j.maxAttempts <= 0 {
		j.maxAttempts = c.cfg.MaxAttempts
	}
	j.tasks = make([]*task, len(spec.Tasks))
	for i, p := range spec.Tasks {
		t := &task{id: fmt.Sprintf("%s-t%d", j.id, i), jobID: j.id, payload: p, state: Pending}
		j.tasks[i] = t
		c.tasks[t.id] = t
		c.queue = append(c.queue, t)
	}
	j.counts[Pending] = len(j.tasks)
	c.counts[Pending] += len(j.tasks)
	c.jobs[j.id] = j
	c.jobOrder = append(c.jobOrder, j.id)
	return j.id, nil
}

// Lease hands the oldest pending task to worker. ok is false when nothing is pending.
func (c *Coordinator) Lease(worker string) (l Lease, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reapLocked()
	c.promoteLocked()
	for len(c.retries) > 0 || c.head < len(c.queue) {
		var t *task
		if len(c.retries) > 0 {
			// Retries first, so a preempted task does not wait behind the whole backlog and
			// become the straggler that sets the makespan.
			t = c.retries[0]
			c.retries[0] = nil
			c.retries = c.retries[1:]
		} else {
			t = c.queue[c.head]
			c.queue[c.head] = nil
			c.head++
		}
		if t.state != Pending {
			continue
		}
		c.compactLocked()
		c.nextToken++
		t.token = c.nextToken
		t.attempts++
		t.worker = worker
		now := c.cfg.Now()
		t.expires = now.Add(c.cfg.LeaseTTL)
		t.history = append(t.history, Attempt{Token: t.token, Worker: worker, Start: now, Outcome: OutcomeRunning})
		c.setStateLocked(t, Leased)
		c.leased[t] = struct{}{}
		c.st.leasesGranted++
		return Lease{
			TaskID: t.id, JobID: t.jobID, Token: t.token, Attempt: t.attempts,
			Payload: t.payload, TTLMs: c.cfg.LeaseTTL.Milliseconds(),
		}, true
	}
	c.compactLocked()
	return Lease{}, false
}

// Heartbeat extends the lease identified by (taskID, token).
func (c *Coordinator) Heartbeat(taskID string, token uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.tasks[taskID]
	if !ok {
		return ErrUnknownTask
	}
	if t.state != Leased || t.token != token {
		c.st.staleHeartbeats++
		for i := range t.history {
			if t.history[i].Token == token {
				t.history[i].LateHeartbeatRejected = true
			}
		}
		return ErrStaleLease
	}
	t.expires = c.cfg.Now().Add(c.cfg.LeaseTTL)
	return nil
}

// Commit records the result of the lease (taskID, token). Repeating a commit that already
// succeeded (same token) is a no-op, so workers can safely retry commits after a network error.
func (c *Coordinator) Commit(worker, taskID string, token uint64, result json.RawMessage) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.tasks[taskID]
	if !ok {
		return ErrUnknownTask
	}
	if t.state == Done && t.token == token {
		c.st.duplicateCommits++
		return nil
	}
	if t.state != Leased || t.token != token {
		c.st.staleCommits++
		for i := range t.history {
			if t.history[i].Token == token {
				t.history[i].LateCommitRejected = true
			}
		}
		return ErrStaleLease
	}
	delete(c.leased, t)
	c.endAttemptLocked(t, OutcomeCommitted)
	t.result = result
	c.setStateLocked(t, Done)
	c.st.commits++
	c.st.commitsByWorker[worker]++
	return nil
}

// Fail releases the lease early because the task returned an error; the task is retried.
func (c *Coordinator) Fail(taskID string, token uint64, reason string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.tasks[taskID]
	if !ok {
		return ErrUnknownTask
	}
	if t.state != Leased || t.token != token {
		return ErrStaleLease
	}
	delete(c.leased, t)
	c.st.failures++
	c.endAttemptLocked(t, OutcomeFailed)
	c.retryLocked(t, reason)
	return nil
}

// Reap requeues every task whose lease has expired and returns how many there were.
func (c *Coordinator) Reap() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reapLocked()
}

func (c *Coordinator) reapLocked() int {
	now := c.cfg.Now()
	n := 0
	for t := range c.leased {
		if now.After(t.expires) {
			delete(c.leased, t)
			c.st.leasesExpired++
			c.endAttemptLocked(t, OutcomeExpired)
			c.retryLocked(t, "lease expired")
			n++
		}
	}
	return n
}

func (c *Coordinator) retryLocked(t *task, reason string) {
	t.lastErr = reason
	if t.attempts >= c.jobs[t.jobID].maxAttempts {
		c.setStateLocked(t, Dead)
		c.st.deadLettered++
		return
	}
	c.setStateLocked(t, Pending)
	if d := c.backoff(t.attempts); d > 0 {
		t.notBefore = c.cfg.Now().Add(d)
		c.delayed = append(c.delayed, t)
		return
	}
	c.retries = append(c.retries, t)
}

// backoff is RetryBackoff * 2^(attempts-1), capped at MaxBackoff.
func (c *Coordinator) backoff(attempts int) time.Duration {
	if c.cfg.RetryBackoff <= 0 || attempts < 1 {
		return 0
	}
	d := c.cfg.RetryBackoff << min(attempts-1, 20)
	return min(d, c.cfg.MaxBackoff)
}

// promoteLocked moves retried tasks whose backoff has passed onto the queue.
func (c *Coordinator) promoteLocked() {
	if len(c.delayed) == 0 {
		return
	}
	now := c.cfg.Now()
	keep := c.delayed[:0]
	for _, t := range c.delayed {
		if now.Before(t.notBefore) {
			keep = append(keep, t)
		} else {
			c.retries = append(c.retries, t)
		}
	}
	clear(c.delayed[len(keep):])
	c.delayed = keep
}

func (c *Coordinator) endAttemptLocked(t *task, outcome string) {
	if n := len(t.history); n > 0 {
		t.history[n-1].End = c.cfg.Now()
		t.history[n-1].Outcome = outcome
	}
}

func (c *Coordinator) setStateLocked(t *task, s State) {
	j := c.jobs[t.jobID]
	j.counts[t.state]--
	c.counts[t.state]--
	t.state = s
	j.counts[s]++
	c.counts[s]++
	if j.finished.IsZero() && j.counts[Done]+j.counts[Dead] == len(j.tasks) {
		j.finished = c.cfg.Now()
	}
}

// compactLocked drops consumed queue entries once they are most of the slice.
func (c *Coordinator) compactLocked() {
	if c.head > 1024 && c.head*2 > len(c.queue) {
		n := copy(c.queue, c.queue[c.head:])
		clear(c.queue[n:])
		c.queue = c.queue[:n]
		c.head = 0
	}
}

type JobStatus struct {
	ID          string     `json:"id"`
	Total       int        `json:"total"`
	Pending     int        `json:"pending"`
	Leased      int        `json:"leased"`
	Done        int        `json:"done"`
	Dead        int        `json:"dead"`
	Finished    bool       `json:"finished"`
	SubmittedAt time.Time  `json:"submitted_at"`
	FinishedAt  *time.Time `json:"finished_at,omitempty"`
	MakespanMs  float64    `json:"makespan_ms,omitempty"`
}

func (c *Coordinator) Job(id string) (JobStatus, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	j, ok := c.jobs[id]
	if !ok {
		return JobStatus{}, ErrUnknownJob
	}
	return c.jobStatusLocked(j), nil
}

func (c *Coordinator) Jobs() []JobStatus {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]JobStatus, 0, len(c.jobOrder))
	for _, id := range c.jobOrder {
		out = append(out, c.jobStatusLocked(c.jobs[id]))
	}
	return out
}

func (c *Coordinator) jobStatusLocked(j *job) JobStatus {
	s := JobStatus{
		ID: j.id, Total: len(j.tasks),
		Pending: j.counts[Pending], Leased: j.counts[Leased], Done: j.counts[Done], Dead: j.counts[Dead],
		SubmittedAt: j.submitted,
	}
	if !j.finished.IsZero() {
		f := j.finished
		s.Finished, s.FinishedAt = true, &f
		s.MakespanMs = float64(f.Sub(j.submitted).Microseconds()) / 1000
	}
	return s
}

type TaskResult struct {
	ID       string          `json:"id"`
	State    State           `json:"state"`
	Attempts int             `json:"attempts"`
	Worker   string          `json:"worker,omitempty"`
	Payload  json.RawMessage `json:"payload"`
	Result   json.RawMessage `json:"result,omitempty"`
	LastErr  string          `json:"last_error,omitempty"`
	History  []Attempt       `json:"history"`
}

// Results returns every task of a job with its committed result, in submission order.
func (c *Coordinator) Results(jobID string) ([]TaskResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	j, ok := c.jobs[jobID]
	if !ok {
		return nil, ErrUnknownJob
	}
	out := make([]TaskResult, len(j.tasks))
	for i, t := range j.tasks {
		out[i] = TaskResult{
			ID: t.id, State: t.state, Attempts: t.attempts, Worker: t.worker,
			Payload: t.payload, Result: t.result, LastErr: t.lastErr,
			History: append([]Attempt(nil), t.history...),
		}
	}
	return out, nil
}

type Stats struct {
	Jobs             int              `json:"jobs"`
	Tasks            int              `json:"tasks"`
	Pending          int              `json:"pending"`
	Leased           int              `json:"leased"`
	Done             int              `json:"done"`
	Dead             int              `json:"dead"`
	LeasesGranted    int64            `json:"leases_granted"`
	LeasesExpired    int64            `json:"leases_expired"`
	Failures         int64            `json:"failures"`
	Commits          int64            `json:"commits"`
	StaleCommits     int64            `json:"stale_commits_rejected"`
	StaleHeartbeats  int64            `json:"stale_heartbeats_rejected"`
	DuplicateCommits int64            `json:"duplicate_commits_ignored"`
	DeadLettered     int64            `json:"dead_lettered"`
	CommitsByWorker  map[string]int64 `json:"commits_by_worker"`
}

func (c *Coordinator) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	byWorker := make(map[string]int64, len(c.st.commitsByWorker))
	for k, v := range c.st.commitsByWorker {
		byWorker[k] = v
	}
	return Stats{
		Jobs: len(c.jobs), Tasks: len(c.tasks),
		Pending: c.counts[Pending], Leased: c.counts[Leased], Done: c.counts[Done], Dead: c.counts[Dead],
		LeasesGranted: c.st.leasesGranted, LeasesExpired: c.st.leasesExpired, Failures: c.st.failures,
		Commits: c.st.commits, StaleCommits: c.st.staleCommits, StaleHeartbeats: c.st.staleHeartbeats, DuplicateCommits: c.st.duplicateCommits,
		DeadLettered: c.st.deadLettered, CommitsByWorker: byWorker,
	}
}
