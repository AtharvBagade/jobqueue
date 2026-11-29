// Package queue holds jobs that are waiting to run.
package queue

import (
	"context"
	"errors"
	"sync"

	"jobqueue/internal/job"
)

// ErrClosed is returned by Enqueue after Close, and by Dequeue once the queue
// is closed and empty.
var ErrClosed = errors.New("queue closed")

// Queue is anything that can hold jobs waiting to run. The worker pool only
// depends on this interface, so a Redis- or SQL-backed queue could replace
// Memory without touching the pool.
type Queue interface {
	// Enqueue adds j, waiting while the queue is full.
	Enqueue(ctx context.Context, j job.Job) error
	// Dequeue removes and returns the oldest job, waiting while the queue is
	// empty.
	Dequeue(ctx context.Context) (job.Job, error)
	// Close stops new jobs from being added. Jobs already queued can still
	// be dequeued. Safe to call more than once.
	Close()
}

// This line fails to compile if *Memory stops satisfying Queue. It costs
// nothing at runtime.
var _ Queue = (*Memory)(nil)

// Memory is a Queue backed by a buffered channel.
//
// Design (the tricky part): never close the jobs channel itself, because a
// send on a closed channel panics, and an Enqueue may be mid-send when Close
// runs. Instead, keep a second channel, done, that Close closes. A closed
// channel can be received from any number of times, which makes it a
// broadcast signal that every waiting goroutine sees at once.
type Memory struct {
	jobs chan job.Job
	done chan struct{}
	once sync.Once
}

// NewMemory returns an empty queue that holds up to capacity jobs.
func NewMemory(capacity int) *Memory {
	jobs := make(chan job.Job, capacity)
	done := make(chan struct{})
	return &Memory{
		jobs: jobs,
		done: done,
		once: sync.Once{},
	}
}

func (q *Memory) Enqueue(ctx context.Context, j job.Job) error {
	select {
	case <-q.done:
		return ErrClosed
	default:
	}

	select {
	case q.jobs <- j:
		return nil
	case <-q.done:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (q *Memory) Dequeue(ctx context.Context) (job.Job, error) {
	select {
	case j := <-q.jobs:
		return j, nil
	case <-q.done:
		return q.drain()
	case <-ctx.Done():
		return job.Job{}, ctx.Err()
	}
}

func (q *Memory) Close() {
	q.once.Do(func() {
		close(q.done)
	})
}

func (q *Memory) drain() (job.Job, error) {
	select {
	case j := <-q.jobs:
		return j, nil
	default:
		return job.Job{}, ErrClosed
	}
}
