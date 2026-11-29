package registry

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
)

func noop(ctx context.Context, payload json.RawMessage) error { return nil }

func TestStep1_RegisterAndLookup(t *testing.T) {
	r := New()
	called := false
	r.Register("greet", func(ctx context.Context, payload json.RawMessage) error {
		called = true
		return nil
	})
	h, err := r.Lookup("greet")
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	h(context.Background(), nil)
	if !called {
		t.Error("Lookup returned a different handler than the one registered")
	}
}

func TestStep1_LookupUnknown(t *testing.T) {
	r := New()
	r.Register("known", noop)
	_, err := r.Lookup("mystery")
	if !errors.Is(err, ErrUnknownType) {
		t.Fatalf("err = %v, want it to wrap ErrUnknownType", err)
	}
	if !strings.Contains(err.Error(), "mystery") {
		t.Errorf("err = %q, want it to name the type %q", err, "mystery")
	}
}

func TestStep1_RegisterPanicsOnMisuse(t *testing.T) {
	tests := []struct {
		name    string
		jobType string
		h       Handler
	}{
		{"empty type", "", noop},
		{"nil handler", "x", nil},
		{"duplicate", "taken", noop},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := New()
			r.Register("taken", noop)
			defer func() {
				if recover() == nil {
					t.Errorf("Register(%q, ...) did not panic", tt.jobType)
				}
			}()
			r.Register(tt.jobType, tt.h)
		})
	}
}

func TestStep1_TypesSorted(t *testing.T) {
	r := New()
	for _, typ := range []string{"c", "a", "b"} {
		r.Register(typ, noop)
	}
	if got, want := r.Types(), []string{"a", "b", "c"}; !slices.Equal(got, want) {
		t.Errorf("Types() = %v, want %v", got, want)
	}
}
