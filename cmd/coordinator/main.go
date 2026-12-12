// Command coordinator runs the spotrun coordinator HTTP server.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/samnevis/spotrun/internal/coord"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7070", "listen address")
	ttl := flag.Duration("lease-ttl", 2*time.Second, "lease duration without a heartbeat")
	maxAttempts := flag.Int("max-attempts", 5, "default attempts per task before dead-lettering")
	backoff := flag.Duration("retry-backoff", 50*time.Millisecond, "delay before a retried task is leased again, doubled per attempt (0 = none)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	c := coord.New(coord.Config{LeaseTTL: *ttl, MaxAttempts: *maxAttempts, RetryBackoff: *backoff})
	go c.RunReaper(ctx, *ttl/4)

	srv := &http.Server{Addr: *addr, Handler: c.Handler()}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		srv.Shutdown(sctx)
	}()
	log.Printf("coordinator listening on %s (lease TTL %s, max attempts %d)", *addr, *ttl, *maxAttempts)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
