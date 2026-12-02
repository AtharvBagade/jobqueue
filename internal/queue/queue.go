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
//
// Admission is synchronised with Close via mu: the closed flag and a
// non-blocking send are checked under the same lock Close uses to set
// closed. That way a job is never accepted after Close returns. When the
// queue is full, Enqueue releases mu and waits on done, ctx, or space
// (signalled by Dequeue) rather than blocking on a send while holding the
// lock — so Close can still wake a blocked Enqueue.
type Memory struct {
	jobs  chan job.Job
	done  chan struct{}
	space chan struct{}

	mu     sync.Mutex
	closed bool
	once   sync.Once
}

// NewMemory returns an empty queue that holds up to capacity jobs.
func NewMemory(capacity int) *Memory {
	return &Memory{
		jobs:  make(chan job.Job, capacity),
		done:  make(chan struct{}),
		space: make(chan struct{}, 1),
	}
}

func (q *Memory) signalSpace() {
	select {
	case q.space <- struct{}{}:
	default:
	}
}

func (q *Memory) Enqueue(ctx context.Context, j job.Job) error {
	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return ErrClosed
		}
		select {
		case q.jobs <- j:
			q.mu.Unlock()
			return nil
		default:
			q.mu.Unlock()
		}

		// Full: wait without mu so Close can proceed and wake us via done.
		select {
		case <-q.done:
			return ErrClosed
		case <-ctx.Done():
			return ctx.Err()
		case <-q.space:
			// A slot may be free; retry the locked non-blocking send.
		}
	}
}

func (q *Memory) Dequeue(ctx context.Context) (job.Job, error) {
	select {
	case j := <-q.jobs:
		q.signalSpace()
		return j, nil
	case <-q.done:
		return q.drain()
	case <-ctx.Done():
		return job.Job{}, ctx.Err()
	}
}

func (q *Memory) Close() {
	q.once.Do(func() {
		q.mu.Lock()
		q.closed = true
		q.mu.Unlock()
		close(q.done)
	})
}

func (q *Memory) drain() (job.Job, error) {
	select {
	case j := <-q.jobs:
		q.signalSpace()
		return j, nil
	default:
		return job.Job{}, ErrClosed
	}
}
