// Package cluster runs a local spotrun cluster as real OS processes (one coordinator, N workers)
// and injects faults into it: SIGKILL a worker (a spot instance reclaimed with no warning) or
// SIGSTOP it for a while and then SIGCONT (a long GC pause or network partition: the worker comes
// back believing it still owns its task).
package cluster

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"sync"
	"syscall"
	"time"
)

type Event struct {
	T      time.Time     `json:"t"`
	Kind   string        `json:"kind"` // start, kill, pause
	Worker string        `json:"worker"`
	Dur    time.Duration `json:"dur,omitempty"` // pause length
}

type Cluster struct {
	Bin, LogDir, URL string
	WorkerFlags      []string // extra flags for every worker started after it is set

	mu      sync.Mutex
	coord   *exec.Cmd
	workers map[string]*exec.Cmd
	paused  map[string]bool
	nextID  int
	events  []Event
	closed  bool
}

// Start launches bin/coordinator on a free localhost port with extra flags and waits until it is up.
func Start(bin, logDir string, coordFlags ...string) (*Cluster, error) {
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		return nil, err
	}
	port, err := freePort()
	if err != nil {
		return nil, err
	}
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	c := &Cluster{Bin: bin, LogDir: logDir, URL: "http://" + addr,
		workers: map[string]*exec.Cmd{}, paused: map[string]bool{}}
	cmd, err := c.spawn("coordinator", "coordinator", append([]string{"-addr", addr}, coordFlags...)...)
	if err != nil {
		return nil, err
	}
	c.coord = cmd
	for i := 0; i < 100; i++ {
		if resp, err := http.Get(c.URL + "/stats"); err == nil {
			resp.Body.Close()
			return c, nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.Close()
	return nil, fmt.Errorf("coordinator at %s did not come up", c.URL)
}

func (c *Cluster) spawn(label, name string, args ...string) (*exec.Cmd, error) {
	logf, err := os.Create(filepath.Join(c.LogDir, label+".log"))
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(filepath.Join(c.Bin, name), args...)
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		logf.Close()
		return nil, err
	}
	go func() { cmd.Wait(); logf.Close() }()
	return cmd, nil
}

// AddWorker starts a new worker process with a fresh id and returns the id.
func (c *Cluster) AddWorker() (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return "", fmt.Errorf("cluster closed")
	}
	id := fmt.Sprintf("w%03d", c.nextID)
	c.nextID++
	cmd, err := c.spawn(id, "worker", append([]string{"-coord", c.URL, "-id", id}, c.WorkerFlags...)...)
	if err != nil {
		return "", err
	}
	c.workers[id] = cmd
	c.events = append(c.events, Event{T: time.Now(), Kind: "start", Worker: id})
	return id, nil
}

// Live returns the ids of running workers that are not paused, sorted.
func (c *Cluster) Live() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	ids := make([]string, 0, len(c.workers))
	for id := range c.workers {
		if !c.paused[id] {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids
}

// Kill sends SIGKILL to a worker: no warning, no cleanup, its lease must expire.
func (c *Cluster) Kill(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	cmd, ok := c.workers[id]
	if !ok {
		return fmt.Errorf("no worker %s", id)
	}
	delete(c.workers, id)
	delete(c.paused, id)
	c.events = append(c.events, Event{T: time.Now(), Kind: "kill", Worker: id})
	return cmd.Process.Signal(syscall.SIGKILL)
}

// Pause freezes a worker with SIGSTOP and resumes it with SIGCONT after d.
func (c *Cluster) Pause(id string, d time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	cmd, ok := c.workers[id]
	if !ok || c.paused[id] {
		return fmt.Errorf("worker %s not running", id)
	}
	if err := cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		return err
	}
	c.paused[id] = true
	c.events = append(c.events, Event{T: time.Now(), Kind: "pause", Worker: id, Dur: d})
	time.AfterFunc(d, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.paused[id] {
			delete(c.paused, id)
			cmd.Process.Signal(syscall.SIGCONT)
		}
	})
	return nil
}

func (c *Cluster) Events() []Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Event(nil), c.events...)
}

// Close kills every process.
func (c *Cluster) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	for id, w := range c.workers {
		w.Process.Signal(syscall.SIGKILL)
		delete(c.workers, id)
	}
	if c.coord != nil {
		c.coord.Process.Signal(syscall.SIGKILL)
	}
}

func (c *Cluster) Post(path string, body, out any) error {
	b, _ := json.Marshal(body)
	resp, err := http.Post(c.URL+path, "application/json", bytes.NewReader(b))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("POST %s: %s", path, resp.Status)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (c *Cluster) Get(path string, out any) error {
	resp, err := http.Get(c.URL + path)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("GET %s: %s", path, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}
