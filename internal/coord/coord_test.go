package coord

import (
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (f *fakeClock) Now() time.Time { f.mu.Lock(); defer f.mu.Unlock(); return f.t }
func (f *fakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	f.t = f.t.Add(d)
	f.mu.Unlock()
}

func newTest(ttl time.Duration, maxAttempts int) (*Coordinator, *fakeClock) {
	clk := &fakeClock{t: time.Unix(1_000_000, 0)}
	return New(Config{LeaseTTL: ttl, MaxAttempts: maxAttempts, Now: clk.Now}), clk
}

func payloads(n int) []json.RawMessage {
	out := make([]json.RawMessage, n)
	for i := range out {
		out[i], _ = json.Marshal(i)
	}
	return out
}

func TestFIFOAndJobCompletes(t *testing.T) {
	c, clk := newTest(time.Second, 3)
	id, err := c.Submit(JobSpec{Tasks: payloads(3)})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		l, ok := c.Lease("w")
		if !ok {
			t.Fatalf("lease %d: nothing pending", i)
		}
		if want := id + "-t" + string(rune('0'+i)); l.TaskID != want {
			t.Fatalf("lease %d: got %s want %s (FIFO)", i, l.TaskID, want)
		}
		clk.Advance(10 * time.Millisecond)
		if err := c.Commit("w", l.TaskID, l.Token, json.RawMessage(`"ok"`)); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := c.Lease("w"); ok {
		t.Fatal("expected empty queue")
	}
	s, _ := c.Job(id)
	if !s.Finished || s.Done != 3 || s.MakespanMs != 30 {
		t.Fatalf("bad status %+v", s)
	}
}

// A worker that stalls past its lease must not be able to commit after the task was re-leased:
// the fencing token rejects it and the retry's result wins.
func TestExpiredLeaseIsFenced(t *testing.T) {
	c, clk := newTest(time.Second, 3)
	c.Submit(JobSpec{Tasks: payloads(1)})
	old, _ := c.Lease("slow")
	clk.Advance(1500 * time.Millisecond)
	retry, ok := c.Lease("fast") // reaps the expired lease, then re-leases
	if !ok || retry.TaskID != old.TaskID || retry.Token <= old.Token || retry.Attempt != 2 {
		t.Fatalf("expected re-lease with higher token, got %+v (old %+v)", retry, old)
	}
	if err := c.Heartbeat(old.TaskID, old.Token); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("stale heartbeat: got %v", err)
	}
	if err := c.Commit("slow", old.TaskID, old.Token, json.RawMessage(`"stale"`)); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("stale commit: got %v", err)
	}
	if err := c.Commit("fast", retry.TaskID, retry.Token, json.RawMessage(`"fresh"`)); err != nil {
		t.Fatal(err)
	}
	// The zombie also cannot overwrite after the task is done.
	if err := c.Commit("slow", old.TaskID, old.Token, json.RawMessage(`"stale"`)); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("stale commit after done: got %v", err)
	}
	res, _ := c.Results("j1")
	if string(res[0].Result) != `"fresh"` {
		t.Fatalf("result overwritten: %s", res[0].Result)
	}
	st := c.Stats()
	if st.LeasesExpired != 1 || st.StaleCommits != 2 || st.Commits != 1 {
		t.Fatalf("bad stats %+v", st)
	}
}

func TestHeartbeatKeepsLease(t *testing.T) {
	c, clk := newTest(time.Second, 3)
	c.Submit(JobSpec{Tasks: payloads(1)})
	l, _ := c.Lease("w")
	for i := 0; i < 5; i++ { // 5 x 800ms = 4s, far past one TTL
		clk.Advance(800 * time.Millisecond)
		if err := c.Heartbeat(l.TaskID, l.Token); err != nil {
			t.Fatalf("heartbeat %d: %v", i, err)
		}
		if n := c.Reap(); n != 0 {
			t.Fatalf("lease reaped despite heartbeats")
		}
	}
	if err := c.Commit("w", l.TaskID, l.Token, nil); err != nil {
		t.Fatal(err)
	}
}

func TestMaxAttemptsDeadLetters(t *testing.T) {
	c, clk := newTest(time.Second, 2)
	id, _ := c.Submit(JobSpec{Tasks: payloads(1)})
	for i := 0; i < 2; i++ {
		if _, ok := c.Lease("w"); !ok {
			t.Fatalf("attempt %d not leased", i+1)
		}
		clk.Advance(2 * time.Second)
		c.Reap()
	}
	if _, ok := c.Lease("w"); ok {
		t.Fatal("task leased after max attempts")
	}
	s, _ := c.Job(id)
	if s.Dead != 1 || !s.Finished {
		t.Fatalf("expected dead-lettered, finished job: %+v", s)
	}
}

func TestFailRetriesThenDone(t *testing.T) {
	c, _ := newTest(time.Second, 3)
	c.Submit(JobSpec{Tasks: payloads(1)})
	l, _ := c.Lease("w")
	if err := c.Fail(l.TaskID, l.Token, "boom"); err != nil {
		t.Fatal(err)
	}
	l2, ok := c.Lease("w")
	if !ok || l2.Attempt != 2 {
		t.Fatalf("expected retry, got %+v", l2)
	}
	c.Commit("w", l2.TaskID, l2.Token, nil)
	if st := c.Stats(); st.Done != 1 || st.Failures != 1 {
		t.Fatalf("bad stats %+v", st)
	}
}

func TestDuplicateCommitIsIdempotent(t *testing.T) {
	c, _ := newTest(time.Second, 3)
	c.Submit(JobSpec{Tasks: payloads(1)})
	l, _ := c.Lease("w")
	for i := 0; i < 3; i++ {
		if err := c.Commit("w", l.TaskID, l.Token, json.RawMessage(`"r"`)); err != nil {
			t.Fatalf("commit %d: %v", i, err)
		}
	}
	if st := c.Stats(); st.Commits != 1 || st.DuplicateCommits != 2 || st.CommitsByWorker["w"] != 1 {
		t.Fatalf("bad stats %+v", st)
	}
}

func TestQueueCompactionKeepsOrder(t *testing.T) {
	c, _ := newTest(time.Second, 3)
	c.Submit(JobSpec{Tasks: payloads(5000)})
	for i := 0; i < 5000; i++ {
		l, ok := c.Lease("w")
		if !ok {
			t.Fatalf("ran out at %d", i)
		}
		var got int
		json.Unmarshal(l.Payload, &got)
		if got != i {
			t.Fatalf("order broken at %d: got %d", i, got)
		}
		c.Commit("w", l.TaskID, l.Token, nil)
	}
	if len(c.queue)-c.head != 0 || len(c.retries) != 0 {
		t.Fatal("queue not empty")
	}
}

func TestRetryBackoffDoubles(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1_000_000, 0)}
	c := New(Config{LeaseTTL: time.Second, MaxAttempts: 10, RetryBackoff: 100 * time.Millisecond, MaxBackoff: 300 * time.Millisecond, Now: clk.Now})
	c.Submit(JobSpec{Tasks: payloads(1)})
	for attempt, wait := range []time.Duration{100, 200, 300, 300} { // doubles, then capped
		l, ok := c.Lease("w")
		if !ok {
			t.Fatalf("attempt %d: not leasable", attempt+1)
		}
		c.Fail(l.TaskID, l.Token, "boom")
		clk.Advance(wait*time.Millisecond - time.Millisecond)
		if _, ok := c.Lease("w"); ok {
			t.Fatalf("attempt %d: leased before its %dms backoff", attempt+1, wait)
		}
		clk.Advance(2 * time.Millisecond)
	}
	if _, ok := c.Lease("w"); !ok {
		t.Fatal("not leasable after backoff")
	}
	if st := c.Stats(); st.Pending != 0 || st.Leased != 1 {
		t.Fatalf("bad stats %+v", st)
	}
}

func TestAttemptHistory(t *testing.T) {
	c, clk := newTest(time.Second, 5)
	c.Submit(JobSpec{Tasks: payloads(1)})
	a1, _ := c.Lease("w1")
	c.Fail(a1.TaskID, a1.Token, "boom")
	a2, _ := c.Lease("w2")
	clk.Advance(2 * time.Second)
	a3, _ := c.Lease("w3")                   // reaps a2
	c.Commit("w2", a2.TaskID, a2.Token, nil) // late, rejected
	c.Commit("w3", a3.TaskID, a3.Token, nil)
	res, _ := c.Results("j1")
	h := res[0].History
	want := []struct {
		worker, outcome string
		late            bool
	}{{"w1", OutcomeFailed, false}, {"w2", OutcomeExpired, true}, {"w3", OutcomeCommitted, false}}
	if len(h) != len(want) {
		t.Fatalf("history %+v", h)
	}
	for i, w := range want {
		if h[i].Worker != w.worker || h[i].Outcome != w.outcome || h[i].LateCommitRejected != w.late || h[i].End.IsZero() {
			t.Fatalf("attempt %d: %+v, want %+v", i, h[i], w)
		}
	}
}

func TestRetriesJumpTheQueue(t *testing.T) {
	c, _ := newTest(time.Second, 3)
	c.Submit(JobSpec{Tasks: payloads(3)})
	l, _ := c.Lease("w")
	c.Fail(l.TaskID, l.Token, "boom")
	next, _ := c.Lease("w")
	if next.TaskID != l.TaskID || next.Attempt != 2 {
		t.Fatalf("expected retry of %s first, got %s attempt %d", l.TaskID, next.TaskID, next.Attempt)
	}
}
