# jobqueue

A concurrent background job processor in Go, exposed as an HTTP service. Clients submit jobs, a fixed pool of workers runs them, and each job's status can be queried while it moves through the system.

Built with the **standard library only**: no frameworks and no third-party dependencies.

## Features

- **Bounded concurrency:** a configurable worker pool (4 in the server) caps how many jobs run at once.
- **Backpressure:** the queue has a fixed capacity (100). A submit that finds no room within 100ms gets `503` instead of hanging.
- **Retries with exponential backoff:** 10ms, 20ms, 40ms, and so on, interruptible by cancellation.
- **Per-attempt timeouts:** enforced through `context.Context`.
- **Panic isolation:** a panicking handler fails its own job; the service keeps running.
- **Status tracking:** `pending → running → succeeded | failed`, with attempt count and last error.
- **Clean shutdown:** Ctrl+C cancels running jobs, stops the workers and exits.

## Quick start

Requires Go 1.27.3 or later.

```sh
git clone https://github.com/AtharvBagade/jobqueue.git
cd jobqueue
go run ./cmd/jobqueue
```

In another terminal:

```sh
# Succeeds
curl -X POST localhost:8080/jobs -d '{"type": "sleep", "payload": {"ms": 300}}'

# Fails after 3 attempts
curl -X POST localhost:8080/jobs -d '{"type": "fail", "payload": {"message": "nope"}, "max_retries": 2}'

# Panics, and the server survives
curl -X POST localhost:8080/jobs -d '{"type": "panic"}'

# Times out
curl -X POST localhost:8080/jobs -d '{"type": "sleep", "payload": {"ms": 5000}, "timeout_ms": 100}'

# See what happened
curl localhost:8080/jobs
```

## Architecture

```
            POST /jobs                       dequeue                  lookup
  client ──────────────▶ api ──▶ queue ──────────────▶ worker pool ──▶ executor ──▶ registry ──▶ handler
     ▲                    │                                 │
     │    GET /jobs       ▼                                 │
     └───────────────── store ◀─────────────────────────────┘
                                   running / succeeded / failed
```

| Package | Responsibility |
|---|---|
| [`internal/job`](internal/job) | Shared types: `Job`, `Status`, `Result` |
| [`internal/registry`](internal/registry) | Maps job types to handler functions |
| [`internal/executor`](internal/executor) | Runs one job: retries, backoff, timeouts, panic recovery |
| [`internal/queue`](internal/queue) | `Queue` interface and a channel-backed in-memory implementation |
| [`internal/worker`](internal/worker) | Pool of goroutines that dequeue, execute and report |
| [`internal/store`](internal/store) | Concurrency-safe record of every job's status |
| [`internal/api`](internal/api) | HTTP handlers, validation and JSON encoding |
| [`cmd/jobqueue`](cmd/jobqueue) | Wiring, demo job types, signal handling |

## Design decisions

### Closing a queue without panics

Sending on a closed channel panics, and a producer may be mid-send when the queue shuts down. So the jobs channel is **never closed**. A separate `done` channel is closed instead (once, guarded by `sync.Once`), which wakes every blocked producer and consumer.

`Enqueue` checks `done` on its own before attempting to send, because `select` picks randomly among ready cases:

```go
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
```

After `Close`, consumers can still drain jobs that were already queued.

### Clear channel ownership

`Pool.Start` returns immediately with a receive-only results channel. Only the pool closes it, from a goroutine that first waits for every worker on a `sync.WaitGroup`. Callers can simply `range` over it.

### Panics become errors

Each attempt runs behind a deferred `recover` that assigns to a named return value, so a panic reaches the caller as an ordinary error wrapping `ErrPanic`, checkable with `errors.Is`.

### Ordering status writes

The API stores a job as `pending` **before** enqueuing it. The other order would let a fast worker write `running` and then have it overwritten by `pending`. If the enqueue fails, the record is deleted.

### Small interfaces at the seams

The worker pool and API depend on the `Queue` interface, not on the in-memory type, so a persistent queue can be added without changing either. A compile-time assertion keeps the implementation honest:

```go
var _ Queue = (*Memory)(nil)
```

## HTTP API

### `POST /jobs`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `type` | string | yes | `sleep`, `fail`, `panic` or `echo` |
| `payload` | JSON | depends on type | Passed unchanged to the handler |
| `max_retries` | integer | no | Retries after the first attempt |
| `timeout_ms` | integer | no | Limit per attempt; `0` means none |

| Response | When |
|---|---|
| `202 Accepted` | `{"id": "job-000001", "status": "pending"}` |
| `400 Bad Request` | Invalid JSON, unknown type or a negative number |
| `503 Service Unavailable` | Queue full or closed |

### `GET /jobs/{id}`

Returns the job, or `404` if the ID is unknown.

```json
{
  "id": "job-000004",
  "type": "sleep",
  "status": "failed",
  "attempts": 1,
  "error": "context deadline exceeded",
  "updated_at": "2026-11-29T14:50:36.584566+05:30"
}
```

### `GET /jobs`

Returns all jobs in submission order.

Errors have the shape `{"error": "message"}`.

### Demo job types

| Type | Payload | Behaviour |
|---|---|---|
| `sleep` | `{"ms": 500}` | Waits, returning early if cancelled |
| `fail` | `{"message": "x"}` | Returns that error |
| `panic` | none | Panics |
| `echo` | any JSON | Logs the payload |

Adding a job type means writing a function with this signature and registering it:

```go
func(ctx context.Context, payload json.RawMessage) error
```

## Testing

```sh
go test -race ./...
```

The tests cover behaviour that is easy to get wrong in concurrent code: concurrent producers and consumers, waking blocked goroutines on close, cancellation during backoff, parallel store access and unique IDs under simultaneous submits. HTTP handlers are tested in memory with `net/http/httptest`.

| Package | Statement coverage |
|---|---|
| `api`, `job`, `registry`, `store` | 100% |
| `executor`, `worker` | 96.2% |
| `queue` | 88.9% |

## Limitations and next steps

This is a single-process service, and these trade-offs are deliberate or still open:

- **No persistence.** A restart loses all jobs, and shutdown abandons queued ones.
- **Unbounded history.** Job records are never evicted, so memory grows with the number of jobs.
- **No upper limits on input.** Request body size, `max_retries` and `timeout_ms` are not capped, and a very large retry count would overflow the backoff calculation.
- **Cooperative timeouts.** A handler that ignores its context cannot be interrupted.
- **Narrow shutdown race.** An enqueue that overlaps `Close` can still be accepted and then never run.
- **No authentication.** The server listens on all interfaces at `:8080` and is meant for local use.

Possible extensions: a persistent `Queue` implementation, backoff with a ceiling and jitter, graceful draining, job cancellation by ID, priorities and metrics.
