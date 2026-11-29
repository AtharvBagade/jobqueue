package store

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"jobqueue/internal/job"
)

func TestStep5_PutGet(t *testing.T) {
	s := New()
	s.Put(Record{ID: "a", Status: job.StatusRunning})
	r, err := s.Get("a")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if r.Status != job.StatusRunning {
		t.Errorf("Status = %q, want %q", r.Status, job.StatusRunning)
	}
	if r.UpdatedAt.IsZero() {
		t.Error("UpdatedAt was not set")
	}
}

func TestStep5_GetMissing(t *testing.T) {
	if _, err := New().Get("nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("err = %v, want ErrNotFound", err)
	}
}

func TestStep5_PutOverwrites(t *testing.T) {
	s := New()
	s.Put(Record{ID: "a", Status: job.StatusPending})
	s.Put(Record{ID: "a", Status: job.StatusSucceeded})
	r, _ := s.Get("a")
	if r.Status != job.StatusSucceeded {
		t.Errorf("Status = %q, want %q", r.Status, job.StatusSucceeded)
	}
}

func TestStep5_Delete(t *testing.T) {
	s := New()
	s.Put(Record{ID: "a"})
	s.Delete("a")
	s.Delete("never existed") // must not panic
	if _, err := s.Get("a"); !errors.Is(err, ErrNotFound) {
		t.Errorf("after Delete, Get err = %v, want ErrNotFound", err)
	}
}

func TestStep5_ListSortedByID(t *testing.T) {
	s := New()
	for _, id := range []string{"c", "a", "b"} {
		s.Put(Record{ID: id})
	}
	got := s.List()
	if len(got) != 3 {
		t.Fatalf("List returned %d records, want 3", len(got))
	}
	for i, want := range []string{"a", "b", "c"} {
		if got[i].ID != want {
			t.Errorf("List()[%d].ID = %q, want %q", i, got[i].ID, want)
		}
	}
}

// This test only proves something when run with the race detector:
//
//	go test -race ./internal/store
func TestStep5_ConcurrentAccess(t *testing.T) {
	s := New()
	var wg sync.WaitGroup
	for g := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 100 {
				id := fmt.Sprintf("job-%d-%d", g, i)
				s.Put(Record{ID: id, Status: job.StatusRunning})
				s.Get(id)
				s.List()
			}
		}()
	}
	wg.Wait()
	if n := len(s.List()); n != 5000 {
		t.Errorf("List returned %d records, want 5000", n)
	}
}
