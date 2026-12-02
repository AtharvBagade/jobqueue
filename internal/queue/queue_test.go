// The _test suffix makes this a separate package, so these tests can only
// use the queue's exported API, the same as any other caller.
package queue_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"jobqueue/internal/job"
	"jobqueue/internal/queue"
)

func TestStep3_FIFO(t *testing.T) {
	ctx := context.Background()
	q := queue.NewMemory(3)
	for _, id := range []string{"a", "b", "c"} {
		if err := q.Enqueue(ctx, job.Job{ID: id}); err != nil {
			t.Fatalf("Enqueue(%s): %v", id, err)
		}
	}
	for _, want := range []string{"a", "b", "c"} {
		j, err := q.Dequeue(ctx)
		if err != nil {
			t.Fatalf("Dequeue: %v", err)
		}
		if j.ID != want {
			t.Errorf("Dequeue got %q, want %q", j.ID, want)
		}
	}
}

func TestStep3_DequeueWaitsForEnqueue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	q := queue.NewMemory(1)
	go func() {
		time.Sleep(20 * time.Millisecond)
		q.Enqueue(ctx, job.Job{ID: "late"})
	}()
	j, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatalf("Dequeue: %v", err)
	}
	if j.ID != "late" {
		t.Errorf("got %q, want %q", j.ID, "late")
	}
}

func TestStep3_CloseDrainsThenErrClosed(t *testing.T) {
	ctx := context.Background()
	q := queue.NewMemory(2)
	q.Enqueue(ctx, job.Job{ID: "a"})
	q.Enqueue(ctx, job.Job{ID: "b"})
	q.Close()
	for _, want := range []string{"a", "b"} {
		j, err := q.Dequeue(ctx)
		if err != nil || j.ID != want {
			t.Fatalf("Dequeue = (%q, %v), want (%q, nil): queued jobs must survive Close", j.ID, err, want)
		}
	}
	if _, err := q.Dequeue(ctx); !errors.Is(err, queue.ErrClosed) {
		t.Errorf("Dequeue on closed, empty queue: err = %v, want ErrClosed", err)
	}
}

func TestStep3_EnqueueAfterClose(t *testing.T) {
	q := queue.NewMemory(1)
	q.Close()
	if err := q.Enqueue(context.Background(), job.Job{ID: "x"}); !errors.Is(err, queue.ErrClosed) {
		t.Errorf("err = %v, want ErrClosed", err)
	}
}

func TestStep3_CloseTwice(t *testing.T) {
	q := queue.NewMemory(1)
	q.Close()
	q.Close() // must not panic
}

func TestStep3_DequeueRespectsContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	q := queue.NewMemory(1)
	if _, err := q.Dequeue(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want context.DeadlineExceeded", err)
	}
}

func TestStep3_EnqueueRespectsContextWhenFull(t *testing.T) {
	q := queue.NewMemory(1)
	if err := q.Enqueue(context.Background(), job.Job{ID: "fills it"}); err != nil {
		t.Fatalf("first Enqueue: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := q.Enqueue(ctx, job.Job{ID: "no room"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want context.DeadlineExceeded", err)
	}
}

func TestStep3_CloseWakesWaitingDequeue(t *testing.T) {
	q := queue.NewMemory(1)
	errc := make(chan error, 1)
	go func() {
		_, err := q.Dequeue(context.Background())
		errc <- err
	}()
	time.Sleep(20 * time.Millisecond)
	q.Close()
	select {
	case err := <-errc:
		if !errors.Is(err, queue.ErrClosed) {
			t.Errorf("err = %v, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Dequeue still blocked 1s after Close")
	}
}

func TestStep3_ConcurrentProducersAndConsumers(t *testing.T) {
	const producers, perProducer, consumers = 4, 250, 4
	ctx := context.Background()
	q := queue.NewMemory(10)

	var prod sync.WaitGroup
	for range producers {
		prod.Add(1)
		go func() {
			defer prod.Done()
			for range perProducer {
				q.Enqueue(ctx, job.Job{})
			}
		}()
	}

	counts := make(chan int, consumers)
	for range consumers {
		go func() {
			n := 0
			for {
				if _, err := q.Dequeue(ctx); err != nil {
					counts <- n
					return
				}
				n++
			}
		}()
	}

	prod.Wait()
	q.Close()
	total := 0
	for range consumers {
		total += <-counts
	}
	if total != producers*perProducer {
		t.Errorf("dequeued %d jobs, want %d", total, producers*perProducer)
	}
}

func TestStep3_CloseWakesWaitingEnqueue(t *testing.T) {
	q := queue.NewMemory(1)
	ctx := context.Background()
	if err := q.Enqueue(ctx, job.Job{ID: "fill"}); err != nil {
		t.Fatalf("fill: %v", err)
	}
	errc := make(chan error, 1)
	go func() {
		errc <- q.Enqueue(ctx, job.Job{ID: "blocked"})
	}()
	time.Sleep(20 * time.Millisecond)
	q.Close()
	select {
	case err := <-errc:
		if !errors.Is(err, queue.ErrClosed) {
			t.Errorf("err = %v, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Enqueue still blocked 1s after Close")
	}
}

// Enqueue and Close must not race such that a job is accepted after Close
// with no way for Dequeue to observe it.
func TestStep3_EnqueueCloseRace(t *testing.T) {
	const rounds, producers = 200, 32
	ctx := context.Background()

	for round := range rounds {
		q := queue.NewMemory(8)

		var (
			wg       sync.WaitGroup
			accepted sync.Mutex
			ids      []string
		)
		wg.Add(producers + 1)
		for n := range producers {
			id := fmt.Sprintf("%d-%d", round, n)
			go func(id string) {
				defer wg.Done()
				err := q.Enqueue(ctx, job.Job{ID: id})
				if err == nil {
					accepted.Lock()
					ids = append(ids, id)
					accepted.Unlock()
					return
				}
				if !errors.Is(err, queue.ErrClosed) {
					t.Errorf("Enqueue: unexpected error %v", err)
				}
			}(id)
		}
		go func() {
			defer wg.Done()
			q.Close()
		}()
		wg.Wait()

		got := make(map[string]struct{}, len(ids))
		for {
			j, err := q.Dequeue(ctx)
			if errors.Is(err, queue.ErrClosed) {
				break
			}
			if err != nil {
				t.Fatalf("Dequeue: %v", err)
			}
			got[j.ID] = struct{}{}
		}
		if len(got) != len(ids) {
			t.Fatalf("round %d: dequeued %d jobs, accepted %d", round, len(got), len(ids))
		}
		for _, id := range ids {
			if _, ok := got[id]; !ok {
				t.Fatalf("round %d: accepted job %q was not available to Dequeue", round, id)
			}
		}
	}
}
