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

	err = runOnce(ctx, handler, j.Payload, j.Timeout)
	// TODO(step 6): retry failed attempts.
	//   - Make up to 1 + j.MaxRetries attempts, stopping at the first success.
	//   - Before retry n (1, 2, ...), wait backoff(n). Wait with a select on
	//     time.After and ctx.Done(), so cancelling ctx interrupts the wait.
	//     If ctx is cancelled, stop retrying and set Err to ctx.Err().
	//   - Attempts is the number of attempts actually made, Err is the last
	//     attempt's error, and Duration covers all attempts and waits.
	return job.Result{
		JobID:    j.ID,
		Err:      err,
		Attempts: 1,
		Duration: time.Since(startTime),
	}
}

// runOnce runs a single attempt of h.
func runOnce(ctx context.Context, h registry.Handler, payload json.RawMessage, timeout time.Duration) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: %v", ErrPanic, r)
		}
	}()
	// TODO(step 6): if timeout > 0, derive a child context with
	// context.WithTimeout, defer its cancel func, and pass the child to h.
	return h(ctx, payload)
}

// backoff returns how long to wait before retry n (1 for the first retry):
// 10ms, 20ms, 40ms, ...
func backoff(n int) time.Duration {
	// TODO(step 6): baseBackoff, doubled n-1 times. A loop works; so does
	// the << operator.
	return 0
}
