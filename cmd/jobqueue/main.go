// Command jobqueue is the job queue HTTP service.
//
//	go run ./cmd/jobqueue
//	curl -X POST localhost:8080/jobs -d '{"type": "sleep", "payload": {"ms": 2000}}'
//	curl localhost:8080/jobs
//
// Ctrl+C aborts: running jobs are cancelled and queued jobs are lost.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"

	"jobqueue/internal/api"
	"jobqueue/internal/executor"
	"jobqueue/internal/queue"
	"jobqueue/internal/registry"
	"jobqueue/internal/store"
	"jobqueue/internal/worker"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	r := registry.New()
	registerHandlers(r)

	q := queue.NewMemory(100)
	s := store.New()
	exe := executor.New(r)

	pool := &worker.Pool{Queue: q, Executor: exe, Workers: 4, Store: s}
	results := pool.Start(ctx)

	// Log every finished job. done is closed once all workers have stopped.
	done := make(chan struct{})
	go func() {
		defer close(done)
		for res := range results {
			log.Printf("job %s finished: attempts=%d duration=%v err=%v",
				res.JobID, res.Attempts, res.Duration, res.Err)
		}
	}()

	srv := &http.Server{Addr: ":8080", Handler: api.New(q, s, r)}
	go func() {
		log.Printf("listening on %s", srv.Addr)
		// ErrServerClosed only means srv.Close was called.
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Printf("http server: %v", err)
			stop() // no server, so shut everything down
		}
	}()

	<-ctx.Done()
	log.Print("shutting down")
	srv.Close()
	q.Close()
	<-done
}
