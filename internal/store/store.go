// Package store records the status of every job, so it can be looked up
// while jobs are running. Many goroutines use it at once.
package store

import (
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"jobqueue/internal/job"
)

// ErrNotFound is returned by Get for an unknown job ID.
var ErrNotFound = errors.New("job not found")

// Record is the latest known state of one job.
type Record struct {
	ID        string
	Type      string
	Status    job.Status
	Attempts  int
	Error     string // empty if there was no error
	UpdatedAt time.Time
}

// Store is an in-memory, concurrency-safe map of job ID to Record.
type Store struct {
	records map[string]Record
	mu      sync.RWMutex
}

// New returns an empty Store.
func New() *Store {
	records := make(map[string]Record)
	return &Store{
		records: records,
	}
}

// Put saves r, replacing any earlier record with the same ID. It sets
// r.UpdatedAt to the current time.
func (s *Store) Put(r Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r.UpdatedAt = time.Now()
	s.records[r.ID] = r
}

// Get returns the record for id, or ErrNotFound.
func (s *Store) Get(id string) (Record, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.records[id]
	if ok {
		return r, nil
	}
	return Record{}, ErrNotFound
}

// Delete removes the record for id. Deleting an unknown id does nothing.
func (s *Store) Delete(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.records, id)
}

// List returns every record, sorted by ID.
func (s *Store) List() []Record {
	s.mu.RLock()
	defer s.mu.RUnlock()
	records := make([]Record, 0, len(s.records))
	for _, r := range s.records {
		records = append(records, r)
	}
	slices.SortFunc(records, func(a, b Record) int {
		return strings.Compare(a.ID, b.ID)
	})
	return records
}
