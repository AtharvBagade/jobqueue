package executor

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"jobqueue/internal/job"
	"jobqueue/internal/registry"
)

var errBoom = errors.New("boom")

// newExecutor returns an Executor whose registry holds just h, as type "t".
func newExecutor(h registry.Handler) *Executor {
	reg := registry.New()
	reg.Register("t", h)
	return New(reg)
}

func TestStep2_Success(t *testing.T) {
	e := newExecutor(func(ctx context.Context, payload json.RawMessage) error {
		time.Sleep(10 * time.Millisecond)
		return nil
	})
	res := e.Execute(context.Background(), job.Job{ID: "ok", Type: "t"})
	if res.JobID != "ok" {
		t.Errorf("JobID = %q, want %q", res.JobID, "ok")
	}
	if res.Err != nil {
		t.Errorf("Err = %v, want nil", res.Err)
	}
	if res.Attempts != 1 {
		t.Errorf("Attempts = %d, want 1", res.Attempts)
	}
	if res.Duration < 10*time.Millisecond {
		t.Errorf("Duration = %v, want at least 10ms", res.Duration)
	}
}

func TestStep2_PayloadReachesHandler(t *testing.T) {
	var got struct{ N int }
	e := newExecutor(func(ctx context.Context, payload json.RawMessage) error {
		return json.Unmarshal(payload, &got)
	})
	res := e.Execute(context.Background(), job.Job{ID: "p", Type: "t", Payload: json.RawMessage(`{"n": 7}`)})
	if res.Err != nil {
		t.Fatalf("Err = %v", res.Err)
	}
	if got.N != 7 {
		t.Errorf("handler decoded N = %d, want 7", got.N)
	}
}

func TestStep2_Error(t *testing.T) {
	e := newExecutor(func(ctx context.Context, payload json.RawMessage) error { return errBoom })
	res := e.Execute(context.Background(), job.Job{ID: "fail", Type: "t"})
	if !errors.Is(res.Err, errBoom) {
		t.Errorf("Err = %v, want errBoom", res.Err)
	}
	if res.Attempts != 1 {
		t.Errorf("Attempts = %d, want 1", res.Attempts)
	}
}

func TestStep2_Panic(t *testing.T) {
	e := newExecutor(func(ctx context.Context, payload json.RawMessage) error { panic("kaboom") })
	res := e.Execute(context.Background(), job.Job{ID: "panic", Type: "t"})
	if !errors.Is(res.Err, ErrPanic) {
		t.Fatalf("Err = %v, want it to wrap ErrPanic", res.Err)
	}
	if !strings.Contains(res.Err.Error(), "kaboom") {
		t.Errorf("Err = %q, want it to mention the panic value %q", res.Err, "kaboom")
	}
}

func TestStep2_UnknownType(t *testing.T) {
	e := newExecutor(func(ctx context.Context, payload json.RawMessage) error { return nil })
	res := e.Execute(context.Background(), job.Job{ID: "u", Type: "nope"})
	if !errors.Is(res.Err, registry.ErrUnknownType) {
		t.Errorf("Err = %v, want it to wrap registry.ErrUnknownType", res.Err)
	}
	if res.Attempts != 0 {
		t.Errorf("Attempts = %d, want 0 (the job never ran)", res.Attempts)
	}
}

func TestStep6_Backoff(t *testing.T) {
	tests := []struct {
		n    int
		want time.Duration
	}{
		{1, 10 * time.Millisecond},
		{2, 20 * time.Millisecond},
		{3, 40 * time.Millisecond},
		{5, 160 * time.Millisecond},
	}
	for _, tt := range tests {
		if got := backoff(tt.n); got != tt.want {
			t.Errorf("backoff(%d) = %v, want %v", tt.n, got, tt.want)
		}
	}
}

func TestStep6_Timeout(t *testing.T) {
	e := newExecutor(func(ctx context.Context, payload json.RawMessage) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
			return nil
		}
	})
	start := time.Now()
	res := e.Execute(context.Background(), job.Job{ID: "slow", Type: "t", Timeout: 20 * time.Millisecond})
	if !errors.Is(res.Err, context.DeadlineExceeded) {
		t.Errorf("Err = %v, want context.DeadlineExceeded", res.Err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Errorf("took %v, the 20ms timeout was not applied", elapsed)
	}
}

func TestStep6_RetryUntilSuccess(t *testing.T) {
	calls := 0
	e := newExecutor(func(ctx context.Context, payload json.RawMessage) error {
		calls++
		if calls < 3 {
			return errBoom
		}
		return nil
	})
	res := e.Execute(context.Background(), job.Job{ID: "flaky", Type: "t", MaxRetries: 5})
	if res.Err != nil {
		t.Errorf("Err = %v, want nil", res.Err)
	}
	if res.Attempts != 3 || calls != 3 {
		t.Errorf("Attempts = %d, calls = %d, want 3 and 3", res.Attempts, calls)
	}
}

func TestStep6_RetriesExhausted(t *testing.T) {
	e := newExecutor(func(ctx context.Context, payload json.RawMessage) error { return errBoom })
	res := e.Execute(context.Background(), job.Job{ID: "doomed", Type: "t", MaxRetries: 2})
	if !errors.Is(res.Err, errBoom) {
		t.Errorf("Err = %v, want errBoom", res.Err)
	}
	if res.Attempts != 3 {
		t.Errorf("Attempts = %d, want 3 (1 attempt + 2 retries)", res.Attempts)
	}
}

func TestStep6_UnknownTypeIsNotRetried(t *testing.T) {
	e := newExecutor(func(ctx context.Context, payload json.RawMessage) error { return nil })
	res := e.Execute(context.Background(), job.Job{ID: "u", Type: "nope", MaxRetries: 5})
	if res.Attempts != 0 {
		t.Errorf("Attempts = %d, want 0", res.Attempts)
	}
}

func TestStep6_CancelDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	time.AfterFunc(5*time.Millisecond, cancel) // fires during the first 10ms backoff

	e := newExecutor(func(ctx context.Context, payload json.RawMessage) error { return errBoom })
	start := time.Now()
	res := e.Execute(ctx, job.Job{ID: "cancelled", Type: "t", MaxRetries: 10})
	if !errors.Is(res.Err, context.Canceled) {
		t.Errorf("Err = %v, want context.Canceled", res.Err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Errorf("took %v, cancelling ctx did not interrupt the backoff", elapsed)
	}
}
