package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"jobqueue/internal/api"
	"jobqueue/internal/job"
	"jobqueue/internal/queue"
	"jobqueue/internal/registry"
	"jobqueue/internal/store"
)

type env struct {
	srv   *api.Server
	queue *queue.Memory
	store *store.Store
}

func newEnv(t *testing.T, capacity int) env {
	t.Helper()
	reg := registry.New()
	reg.Register("sleep", func(ctx context.Context, payload json.RawMessage) error { return nil })
	q := queue.NewMemory(capacity)
	s := store.New()
	return env{srv: api.New(q, s, reg), queue: q, store: s}
}

// do sends a request to the server in memory (no network) and returns the
// recorded response. httptest.NewRecorder is an http.ResponseWriter that
// remembers what was written to it.
func (e env) do(method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	e.srv.ServeHTTP(rec, req)
	return rec
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("response is not valid JSON (%v): %q", err, rec.Body.String())
	}
	return v
}

type submitResp struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

type jobResp struct {
	ID       string  `json:"id"`
	Type     string  `json:"type"`
	Status   string  `json:"status"`
	Attempts int     `json:"attempts"`
	Error    *string `json:"error"` // a pointer, to tell "absent" from ""
}

func TestStep7_Submit(t *testing.T) {
	e := newEnv(t, 10)
	rec := e.do("POST", "/jobs", `{"type": "sleep", "payload": {"ms": 5}, "max_retries": 2, "timeout_ms": 1500}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body %q", rec.Code, rec.Body)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	resp := decode[submitResp](t, rec)
	if resp.ID == "" || resp.Status != "pending" {
		t.Errorf("response = %+v, want an id and status pending", resp)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	j, err := e.queue.Dequeue(ctx)
	if err != nil {
		t.Fatalf("nothing was enqueued: %v", err)
	}
	if j.ID != resp.ID || j.Type != "sleep" || j.MaxRetries != 2 || j.Timeout != 1500*time.Millisecond {
		t.Errorf("enqueued %+v, want ID %s, type sleep, 2 retries, 1.5s timeout", j, resp.ID)
	}
	if string(j.Payload) != `{"ms": 5}` {
		t.Errorf("payload = %s, want it passed through unchanged", j.Payload)
	}
	if r, err := e.store.Get(resp.ID); err != nil || r.Status != job.StatusPending {
		t.Errorf("store record = %+v, %v; want status pending", r, err)
	}
}

func TestStep7_SubmitRejectsBadRequests(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{"invalid JSON", `{"type": `},
		{"missing type", `{"payload": {}}`},
		{"unknown type", `{"type": "mystery"}`},
		{"negative retries", `{"type": "sleep", "max_retries": -1}`},
		{"negative timeout", `{"type": "sleep", "timeout_ms": -5}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t, 10)
			rec := e.do("POST", "/jobs", tt.body)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want 400", rec.Code)
			}
			if resp := decode[map[string]string](t, rec); resp["error"] == "" {
				t.Errorf(`body = %q, want {"error": "..."}`, rec.Body)
			}
			if n := len(e.store.List()); n != 0 {
				t.Errorf("store has %d records, want 0 for a rejected job", n)
			}
		})
	}
}

func TestStep7_SubmitWhenQueueFull(t *testing.T) {
	e := newEnv(t, 1)
	if rec := e.do("POST", "/jobs", `{"type": "sleep"}`); rec.Code != http.StatusAccepted {
		t.Fatalf("first submit: status = %d, want 202", rec.Code)
	}
	if rec := e.do("POST", "/jobs", `{"type": "sleep"}`); rec.Code != http.StatusServiceUnavailable {
		t.Errorf("submit to full queue: status = %d, want 503", rec.Code)
	}
	if n := len(e.store.List()); n != 1 {
		t.Errorf("store has %d records, want 1 (the rejected job must be removed)", n)
	}
}

func TestStep7_SubmitWhenClosed(t *testing.T) {
	e := newEnv(t, 10)
	e.queue.Close()
	if rec := e.do("POST", "/jobs", `{"type": "sleep"}`); rec.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", rec.Code)
	}
}

func TestStep7_GetJob(t *testing.T) {
	e := newEnv(t, 10)
	id := decode[submitResp](t, e.do("POST", "/jobs", `{"type": "sleep"}`)).ID

	rec := e.do("GET", "/jobs/"+id, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	got := decode[jobResp](t, rec)
	if got.ID != id || got.Type != "sleep" || got.Status != "pending" {
		t.Errorf("job = %+v, want id %s, type sleep, status pending", got, id)
	}
	if got.Error != nil {
		t.Errorf(`"error" = %q, want it left out (omitempty)`, *got.Error)
	}
}

func TestStep7_GetJobShowsError(t *testing.T) {
	e := newEnv(t, 10)
	e.store.Put(store.Record{ID: "x", Type: "sleep", Status: job.StatusFailed, Attempts: 3, Error: "boom"})
	got := decode[jobResp](t, e.do("GET", "/jobs/x", ""))
	if got.Status != "failed" || got.Attempts != 3 || got.Error == nil || *got.Error != "boom" {
		t.Errorf("job = %+v, want failed, 3 attempts, error boom", got)
	}
}

func TestStep7_GetMissingJob(t *testing.T) {
	e := newEnv(t, 10)
	if rec := e.do("GET", "/jobs/nope", ""); rec.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404", rec.Code)
	}
}

func TestStep7_ListJobs(t *testing.T) {
	e := newEnv(t, 10)
	if got := e.do("GET", "/jobs", "").Body.String(); strings.TrimSpace(got) != "[]" {
		t.Errorf("empty list body = %q, want []", got)
	}
	var ids []string
	for range 3 {
		ids = append(ids, decode[submitResp](t, e.do("POST", "/jobs", `{"type": "sleep"}`)).ID)
	}
	got := decode[[]jobResp](t, e.do("GET", "/jobs", ""))
	if len(got) != 3 {
		t.Fatalf("listed %d jobs, want 3", len(got))
	}
	for i, id := range ids {
		if got[i].ID != id {
			t.Errorf("list[%d].ID = %s, want %s (submission order)", i, got[i].ID, id)
		}
	}
}

func TestStep7_ConcurrentSubmitsGetUniqueIDs(t *testing.T) {
	e := newEnv(t, 100)
	var mu sync.Mutex
	seen := map[string]bool{}
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := e.do("POST", "/jobs", `{"type": "sleep"}`)
			var resp submitResp
			json.Unmarshal(rec.Body.Bytes(), &resp)
			mu.Lock()
			seen[resp.ID] = true
			mu.Unlock()
		}()
	}
	wg.Wait()
	if len(seen) != 50 || seen[""] {
		t.Errorf("got %d distinct IDs from 50 submits, want 50", len(seen))
	}
}
