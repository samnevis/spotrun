// Command worker runs one spotrun worker process executing the synthetic hash-chain task.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/samnevis/spotrun/internal/task"
	"github.com/samnevis/spotrun/internal/worker"
)

func main() {
	coordURL := flag.String("coord", "http://127.0.0.1:7070", "coordinator base URL")
	host, _ := os.Hostname()
	id := flag.String("id", fmt.Sprintf("%s-%d", host, os.Getpid()), "worker id")
	delayP := flag.Float64("commit-delay-p", 0, "fault injection: probability of holding a finished result before committing")
	delay := flag.Duration("commit-delay", 2*time.Second, "fault injection: how long to hold it")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	w := &worker.Worker{
		ID: *id, Coord: *coordURL, Exec: task.Exec,
		Client:       &http.Client{Timeout: 10 * time.Second},
		CommitDelayP: *delayP, CommitDelay: *delay,
	}
	log.Printf("worker %s -> %s", *id, *coordURL)
	w.Run(ctx)
	c := w.Counts()
	log.Printf("worker %s stopped: %d completed, %d abandoned, %d failed", *id, c.Completed, c.Abandoned, c.Failed)
}
