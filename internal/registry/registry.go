// Package registry maps job types to the functions that run them.
package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

// Handler runs one job of a particular type. It decodes payload itself, and
// it should return early when ctx is cancelled.
type Handler func(ctx context.Context, payload json.RawMessage) error

// ErrUnknownType is returned (wrapped) by Lookup for a type with no handler.
var ErrUnknownType = errors.New("unknown job type")

// Registry maps job types to handlers.
//
// Register every handler at startup, before any worker or HTTP request calls
// Lookup. After that the map is only read, and concurrent reads of a map are
// safe, so no mutex is needed. Calling Register while others Lookup is a
// data race.
type Registry struct {
	handlers map[string]Handler
}

// New returns an empty Registry.
func New() *Registry {
	return &Registry{
		handlers: make(map[string]Handler),
	}
}

// Register adds h as the handler for jobType.
//
// It panics if jobType is empty, h is nil, or jobType is already registered.
// These are bugs in the program's setup, not runtime conditions to handle,
// and the standard library does the same (see http.ServeMux.Handle). The
// rule of thumb: return an error for things that can go wrong at runtime,
// panic for things that mean the code is wrong.
func (r *Registry) Register(jobType string, h Handler) {
	switch {
	case jobType == "":
		panic("registry job type is empty")
	case h == nil:
		panic("registry handler is nil")
	case r.handlers[jobType] != nil:
		panic("registry job type already registered: " + jobType)
	}
	r.handlers[jobType] = h
}

// Lookup returns the handler for jobType. For an unknown type, it returns an
// error that wraps ErrUnknownType and includes the type name.
func (r *Registry) Lookup(jobType string) (Handler, error) {
	h, ok := r.handlers[jobType]
	if !ok {
		return nil, fmt.Errorf("%w %q", ErrUnknownType, jobType)
	}
	return h, nil
}

// Types returns every registered type, sorted.
func (r *Registry) Types() []string {
	types := make([]string, 0, len(r.handlers))
	for k := range r.handlers {
		types = append(types, k)
	}
	slices.Sort(types)
	return types
}
