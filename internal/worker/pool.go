// Package worker runs jobs from a queue on a fixed number of goroutines.
package worker

import (
	"context"
	"sync"

	"jobqueue/internal/executor"
	"jobqueue/internal/job"
	"jobqueue/internal/queue"
	"jobqueue/internal/store"
)

// Pool pulls jobs from Queue and runs them with Executor, on Workers
// goroutines at once.
type Pool struct {
	Queue    queue.Queue
	Executor *executor.Executor
	Workers  int          // number of concurrent workers; Start treats values below 1 as 1
	Store    *store.Store // optional; nil means statuses aren't tracked
}

// Start starts the workers and returns right away. Each finished job's Result
// is sent on the returned channel. The channel is closed once every worker
// has stopped, which happens when the queue is closed and empty or ctx is
// cancelled. The caller must keep reading until then, or workers will block
// trying to send.
func (p *Pool) Start(ctx context.Context) <-chan job.Result {
	results := make(chan job.Result)

	var wg sync.WaitGroup
	for range max(p.Workers, 1) {
		wg.Go(func() {
			p.work(ctx, results)
		})
	}
	go func() {
		wg.Wait()
		close(results)
	}()

	return results
}

// work is one worker's loop.
func (p *Pool) work(ctx context.Context, results chan<- job.Result) {
	for {
		j, err := p.Queue.Dequeue(ctx)
		if err != nil {
			return
		}

		r := store.Record{
			ID:     j.ID,
			Type:   j.Type,
			Status: job.StatusRunning,
		}
		if p.Store != nil {
			p.Store.Put(r)
		}

		res := p.Executor.Execute(ctx, j)
		if p.Store != nil {
			r.Status = job.StatusSucceeded
			if res.Err != nil {
				r.Status = job.StatusFailed
				r.Error = res.Err.Error()
			}
			r.Attempts = res.Attempts
			p.Store.Put(r)
		}

		select {
		case results <- res:
		case <-ctx.Done():
			return
		}
	}
}
