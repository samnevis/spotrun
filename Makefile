GO ?= $(shell command -v go 2>/dev/null || echo $(HOME)/.local/go/bin/go)

.PHONY: build test bench chaos quick-bench clean

build:
	$(GO) build -o bin/ ./cmd/...

test:
	$(GO) vet ./...
	$(GO) test -race -count=1 ./...

# M1: real coordinator + worker processes.
# Scaling: 10k tasks of ~5 ms each, 1/2/4/8 workers.
# Ceiling: 20k empty tasks, so the run measures only coordinator + HTTP overhead per task.
bench: build
	$(GO) run ./cmd/bench -bin bin -out results -name m1_scaling -tasks 10000 -iters 100000 -workers 1,2,4,8 \
		-title "M1 scaling: 10k tasks of ~5 ms, no failures"
	$(GO) run ./cmd/bench -bin bin -out results -name m1_ceiling -tasks 20000 -iters 0 -workers 1,4,8,16 \
		-title "M1 coordinator ceiling: 20k empty tasks, no failures"

# M2: kill and pause workers at several rates; correctness checker after every run.
chaos: build
	$(GO) run ./cmd/chaos -bin bin -out results -name m2

quick-bench: build
	$(GO) run ./cmd/bench -bin bin -out results/quick -tasks 1000 -workers 2,8

clean:
	rm -rf bin results/logs results/quick
