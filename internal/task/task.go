// Package task is the synthetic workload: a chain of SHA-256 hashes. It burns a set amount of CPU,
// and its result is deterministic, so a checker can recompute every committed result.
package task

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

type Payload struct {
	Seed  uint64 `json:"seed"`
	Iters int    `json:"iters"` // number of chained hashes; ~4M/s on one Apple M-series core
}

// Run hashes the seed Iters times, checking ctx every few thousand hashes so a cancelled
// task stops quickly.
func Run(ctx context.Context, p Payload) (string, error) {
	var b [32]byte
	binary.LittleEndian.PutUint64(b[:8], p.Seed)
	h := sha256.Sum256(b[:])
	for i := 0; i < p.Iters; i++ {
		if i&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return "", err
			}
		}
		h = sha256.Sum256(h[:])
	}
	return hex.EncodeToString(h[:]), nil
}

// Exec adapts Run to the worker's opaque-payload interface: JSON payload in, JSON string out.
func Exec(ctx context.Context, raw json.RawMessage) (json.RawMessage, error) {
	var p Payload
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("bad payload: %w", err)
	}
	h, err := Run(ctx, p)
	if err != nil {
		return nil, err
	}
	return json.Marshal(h)
}

// Verify recomputes a payload and reports whether result matches.
func Verify(rawPayload, rawResult json.RawMessage) bool {
	var p Payload
	var got string
	if json.Unmarshal(rawPayload, &p) != nil || json.Unmarshal(rawResult, &got) != nil {
		return false
	}
	want, _ := Run(context.Background(), p)
	return got == want
}

// Make builds n payloads with seeds 0..n-1.
func Make(n, iters int) []json.RawMessage {
	out := make([]json.RawMessage, n)
	for i := range out {
		out[i], _ = json.Marshal(Payload{Seed: uint64(i), Iters: iters})
	}
	return out
}
