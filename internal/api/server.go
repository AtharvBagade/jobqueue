// Package api is the HTTP interface to the job queue.
package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"jobqueue/internal/job"
	"jobqueue/internal/queue"
	"jobqueue/internal/registry"
	"jobqueue/internal/store"
)

// enqueueTimeout is how long a submit waits for room in a full queue before
// giving up with 503.
const enqueueTimeout = 100 * time.Millisecond

// The JSON shapes of the API. The `json:"..."` struct tags set the field
// names on the wire; without them encoding/json would use the Go names
// (ID, MaxRetries). These are separate from job.Job and store.Record on
// purpose, so the internal types can change without breaking clients.

type submitRequest struct {
	Type       string          `json:"type"`
	Payload    json.RawMessage `json:"payload"`
	MaxRetries int             `json:"max_retries"`
	TimeoutMS  int             `json:"timeout_ms"`
}

type submitResponse struct {
	ID     string     `json:"id"`
	Status job.Status `json:"status"`
}

type jobView struct {
	ID        string     `json:"id"`
	Type      string     `json:"type"`
	Status    job.Status `json:"status"`
	Attempts  int        `json:"attempts"`
	Error     string     `json:"error,omitempty"` // omitempty: left out when ""
	UpdatedAt time.Time  `json:"updated_at"`
}

type errorResponse struct {
	Error string `json:"error"`
}

// Server handles HTTP requests. It implements http.Handler, so it can be
// passed straight to http.Server or httptest.
type Server struct {
	queue    queue.Queue
	store    *store.Store
	registry *registry.Registry
	mux      *http.ServeMux
	count    atomic.Int64
}

// New returns a Server that submits jobs to q, records them in s, and
// accepts only job types registered in reg.
func New(q queue.Queue, s *store.Store, reg *registry.Registry) *Server {
	srv := &Server{queue: q, store: s, registry: reg, mux: http.NewServeMux()}
	srv.mux.HandleFunc("POST /jobs", srv.handleSubmit)
	srv.mux.HandleFunc("GET /jobs/{id}", srv.handleGet)
	srv.mux.HandleFunc("GET /jobs", srv.handleList)
	return srv
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

// handleSubmit implements POST /jobs.
func (s *Server) handleSubmit(w http.ResponseWriter, r *http.Request) {
	var inp submitRequest
	err := json.NewDecoder(r.Body).Decode(&inp)
	if err != nil {
		writeError(w, http.StatusBadRequest, "Invalid JSON")
		return
	}

	_, err = s.registry.Lookup(inp.Type)
	if err != nil {
		writeError(w, http.StatusBadRequest, "Invalid Type")
		return
	}

	if inp.MaxRetries < 0 {
		writeError(w, http.StatusBadRequest, "Max Retries cannot be negative")
		return
	}

	if inp.TimeoutMS < 0 {
		writeError(w, http.StatusBadRequest, "Timeout cannot be negative")
		return
	}

	id := s.generateNewID()

	// Save the record before enqueuing, so a fast worker cannot have its
	// "running" update overwritten by "pending".
	s.store.Put(store.Record{
		ID:     id,
		Type:   inp.Type,
		Status: job.StatusPending,
	})

	j := job.Job{
		ID:         id,
		Type:       inp.Type,
		Payload:    inp.Payload,
		MaxRetries: inp.MaxRetries,
		Timeout:    time.Duration(inp.TimeoutMS) * time.Millisecond,
	}

	ctx, cancel := context.WithTimeout(r.Context(), enqueueTimeout)
	defer cancel()

	if err := s.queue.Enqueue(ctx, j); err != nil {
		s.store.Delete(id)
		writeError(w, http.StatusServiceUnavailable, "Could not add job, queue unavailable")
		return
	}

	writeJSON(w, http.StatusAccepted, submitResponse{ID: id, Status: job.StatusPending})
}

// handleGet implements GET /jobs/{id}.
func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	rec, err := s.store.Get(id)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, toView(rec))
}

// handleList implements GET /jobs.
func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	recs := s.store.List()
	jobs := make([]jobView, 0, len(recs))
	for _, rec := range recs {
		jobs = append(jobs, toView(rec))
	}
	writeJSON(w, http.StatusOK, jobs)
}

// toView converts a store record to its JSON shape.
func toView(r store.Record) jobView {
	return jobView{
		ID:        r.ID,
		Error:     r.Error,
		Attempts:  r.Attempts,
		Status:    r.Status,
		UpdatedAt: r.UpdatedAt,
		Type:      r.Type,
	}
}

func (s *Server) generateNewID() string {
	n := s.count.Add(1)
	return fmt.Sprintf("job-%06d", n)
}

// writeJSON sends v as a JSON response with the given status code.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

// writeError sends {"error": msg} with the given status code.
func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorResponse{Error: msg})
}
