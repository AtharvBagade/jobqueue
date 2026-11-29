package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	"jobqueue/internal/registry"
)

// registerHandlers adds the demo job types to reg.
func registerHandlers(reg *registry.Registry) {
	reg.Register("sleep", handleSleep)
	reg.Register("fail", handleFail)
	reg.Register("panic", handlePanic)
	reg.Register("echo", handleEcho)
}

// handleSleep waits for the requested number of milliseconds, returning early
// if ctx is cancelled.
func handleSleep(ctx context.Context, payload json.RawMessage) error {
	var in struct {
		MS int `json:"ms"`
	}
	if err := json.Unmarshal(payload, &in); err != nil {
		return err
	}

	select {
	case <-time.After(time.Duration(in.MS) * time.Millisecond):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// handleFail always fails with the requested message.
func handleFail(ctx context.Context, payload json.RawMessage) error {
	var in struct {
		Message string `json:"message"`
	}
	if err := json.Unmarshal(payload, &in); err != nil {
		return err
	}
	return errors.New(in.Message)
}

// handlePanic panics, to show the executor surviving it.
func handlePanic(ctx context.Context, payload json.RawMessage) error {
	panic("panic job: panicking on purpose")
}

// handleEcho logs the raw payload.
func handleEcho(ctx context.Context, payload json.RawMessage) error {
	log.Printf("echo: %s", payload)
	return nil
}
