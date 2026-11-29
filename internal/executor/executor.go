// Package executor runs a single job: it finds the job's handler, runs it
// with retries and a timeout per attempt, and turns whatever happens
// (including a panic) into a Result.
package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"jobqueue/internal/job"
	"jobqueue/internal/registry"
)

// ErrPanic is wrapped into Result.Err when a handler panics, so callers can
// check for it with errors.Is(res.Err, executor.ErrPanic).
var ErrPanic = errors.New("handler panicked")

// baseBackoff is the wait before the first retry. Each later retry waits
// twice as long as the one before.
const baseBackoff = 10 * time.Millisecond

// Executor runs jobs using the handlers in a registry.
type Executor struct {
	registry *registry.Registry
}

// New returns an Executor that looks up handlers in reg.
func New(reg *registry.Registry) *Executor {
	return &Executor{registry: reg}
}

// Execute runs j and reports what happened. It never panics, even if the
// handler does.
func (e *Executor) Execute(ctx context.Context, j job.Job) job.Result {
	handler, err := e.registry.Lookup(j.Type)
	if err != nil {
		return job.Result{
			JobID: j.ID,
			Err:   err,
		}
	}

	startTime := time.Now()
	attempts := 0

retry:
	for {
		attempts++
		err = runOnce(ctx, handler, j.Payload, j.Timeout)
		// Stop on success, or when there are no retries left.
		if err == nil || attempts > j.MaxRetries {
			break
		}

		select {
		case <-time.After(backoff(attempts)):
		case <-ctx.Done():
			err = ctx.Err()
			break retry
		}
	}

	return job.Result{
		JobID:    j.ID,
		Err:      err,
		Attempts: attempts,
		Duration: time.Since(startTime),
	}
}

// runOnce runs a single attempt of h.
func runOnce(ctx context.Context, h registry.Handler, payload json.RawMessage, timeout time.Duration) (err error) {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: %v", ErrPanic, r)
		}
	}()
	return h(ctx, payload)
}

// backoff returns how long to wait before retry n (1 for the first retry):
// 10ms, 20ms, 40ms, ...
func backoff(n int) time.Duration {
	if n > 0 {
		return baseBackoff << (n - 1)
	}
	return 0
}
