package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"jobqueue/internal/executor"
	"jobqueue/internal/job"
	"jobqueue/internal/queue"
	"jobqueue/internal/registry"
	"jobqueue/internal/store"
	"jobqueue/internal/worker"
)

// handlerFunc shortens the handler signature in these tests.
type handlerFunc = func(ctx context.Context, payload json.RawMessage) error

func newExecutor(handlers map[string]handlerFunc) *executor.Executor {
	reg := registry.New()
	for typ, h := range handlers {
		reg.Register(typ, h)
	}
	return executor.New(reg)
}

// closedQueue returns a queue holding jobs that has already been closed, so
// a pool will drain it and stop.
func closedQueue(t *testing.T, jobs ...job.Job) *queue.Memory {
	t.Helper()
	q := queue.NewMemory(len(jobs))
	for _, j := range jobs {
		if err := q.Enqueue(context.Background(), j); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
	}
	q.Close()
	return q
}

func collect(results <-chan job.Result) []job.Result {
	var out []job.Result
	for r := range results {
		out = append(out, r)
	}
	return out
}

func TestStep4_RunsEveryJob(t *testing.T) {
	var ran atomic.Int32
	e := newExecutor(map[string]handlerFunc{"count": func(ctx context.Context, payload json.RawMessage) error {
		ran.Add(1)
		return nil
	}})
	var jobs []job.Job
	for i := range 20 {
		jobs = append(jobs, job.Job{ID: fmt.Sprint(i), Type: "count"})
	}
	p := &worker.Pool{Queue: closedQueue(t, jobs...), Executor: e, Workers: 4}
	results := collect(p.Start(context.Background()))

	if len(results) != 20 {
		t.Errorf("got %d results, want 20", len(results))
	}
	if n := ran.Load(); n != 20 {
		t.Errorf("%d handlers ran, want 20", n)
	}
	seen := map[string]bool{}
	for _, r := range results {
		if seen[r.JobID] {
			t.Errorf("job %s reported twice", r.JobID)
		}
		seen[r.JobID] = true
	}
}

func TestStep4_WorkersRunInParallel(t *testing.T) {
	e := newExecutor(map[string]handlerFunc{"sleep": func(ctx context.Context, payload json.RawMessage) error {
		time.Sleep(100 * time.Millisecond)
		return nil
	}})
	var jobs []job.Job
	for i := range 4 {
		jobs = append(jobs, job.Job{ID: fmt.Sprint(i), Type: "sleep"})
	}
	p := &worker.Pool{Queue: closedQueue(t, jobs...), Executor: e, Workers: 4}
	start := time.Now()
	results := collect(p.Start(context.Background()))
	if len(results) != 4 {
		t.Fatalf("got %d results, want 4", len(results))
	}
	if elapsed := time.Since(start); elapsed > 250*time.Millisecond {
		t.Errorf("4 jobs of 100ms on 4 workers took %v; are they running one at a time?", elapsed)
	}
}

func TestStep4_ZeroWorkersMeansOne(t *testing.T) {
	e := newExecutor(map[string]handlerFunc{"ok": func(ctx context.Context, payload json.RawMessage) error { return nil }})
	p := &worker.Pool{Queue: closedQueue(t, job.Job{ID: "solo", Type: "ok"}), Executor: e, Workers: 0}
	if results := collect(p.Start(context.Background())); len(results) != 1 {
		t.Errorf("got %d results, want 1", len(results))
	}
}

func TestStep4_StopsWhenContextCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	q := queue.NewMemory(1) // never closed: only cancelling ctx can stop the pool
	p := &worker.Pool{Queue: q, Executor: newExecutor(nil), Workers: 3}
	results := p.Start(ctx)

	time.AfterFunc(20*time.Millisecond, cancel)
	done := make(chan struct{})
	go func() {
		collect(results)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("results channel still open 1s after ctx was cancelled")
	}
}

func TestStep5_PoolTracksStatus(t *testing.T) {
	e := newExecutor(map[string]handlerFunc{
		"ok":  func(ctx context.Context, payload json.RawMessage) error { return nil },
		"bad": func(ctx context.Context, payload json.RawMessage) error { return errors.New("boom") },
	})
	s := store.New()
	q := closedQueue(t, job.Job{ID: "1", Type: "ok"}, job.Job{ID: "2", Type: "bad"})
	p := &worker.Pool{Queue: q, Executor: e, Workers: 2, Store: s}
	collect(p.Start(context.Background()))

	ok, err := s.Get("1")
	if err != nil {
		t.Fatalf("Get(1): %v", err)
	}
	if ok.Type != "ok" || ok.Status != job.StatusSucceeded || ok.Attempts != 1 || ok.Error != "" {
		t.Errorf("job 1 = %+v, want type ok, succeeded, 1 attempt, no error", ok)
	}
	bad, err := s.Get("2")
	if err != nil {
		t.Fatalf("Get(2): %v", err)
	}
	if bad.Type != "bad" || bad.Status != job.StatusFailed || bad.Error != "boom" {
		t.Errorf("job 2 = %+v, want type bad, failed with error %q", bad, "boom")
	}
}
