// Package job defines the types every other package shares: what a job is,
// what state it can be in, and what running it produced.
package job

import (
	"encoding/json"
	"time"
)

// Job is one unit of work waiting to be run.
type Job struct {
	ID string

	// Type picks the handler that runs this job, e.g. "send_email".
	Type string

	// Payload is the handler's input, kept as raw JSON. Only the handler
	// knows its shape, so only the handler decodes it.
	Payload json.RawMessage

	// MaxRetries is how many times to retry after the first attempt fails.
	// 0 means run once.
	MaxRetries int

	// Timeout limits each attempt. 0 means no limit.
	Timeout time.Duration
}

// Status is where a job is in its lifecycle.
type Status string

const (
	StatusPending   Status = "pending"
	StatusRunning   Status = "running"
	StatusSucceeded Status = "succeeded"
	StatusFailed    Status = "failed"
)

// IsTerminal reports whether a job in this status is finished for good.
func (s Status) IsTerminal() bool {
	switch s {
	case StatusSucceeded, StatusFailed:
		return true
	}
	return false
}

// Result is what running a job produced.
type Result struct {
	JobID    string
	Err      error // nil if the job succeeded
	Attempts int   // 0 if the job never ran (e.g. unknown type)
	Duration time.Duration
}
