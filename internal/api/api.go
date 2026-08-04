// Package api is the tenant-facing HTTP surface. Its job under saturation is
// to say no quickly: a request that cannot be queued is refused with 429 and
// a Retry-After before it costs the database anything, so the latency of the
// requests that are accepted stays bounded.
package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lifecycle"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/spec"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/telemetry"
)

type Config struct {
	// MaxInflight bounds concurrent requests that touch the database. Past
	// it, requests are shed rather than queued in the server, because a queue
	// in front of the database only converts overload into latency.
	MaxInflight int
	// MaxQueued bounds queued jobs across all tenants. Each tenant also has
	// its own bound, enforced by the store.
	MaxQueued int
	// DepthEvery is how often the global queue depth is re-read. The check is
	// against a cached value, so it can lag by this much.
	DepthEvery time.Duration
	// Backpressure switches every shedding check off when false. It exists
	// for the negative control, which must show what happens without it.
	Backpressure bool
}

type Server struct {
	store *store.Store
	cfg   Config
	slots chan struct{}
	depth atomic.Int64

	mu     sync.Mutex
	tokens map[string]tokenEntry
}

type tokenEntry struct {
	tenant store.Tenant
	until  time.Time
}

func New(s *store.Store, cfg Config) *Server {
	return &Server{store: s, cfg: cfg, slots: make(chan struct{}, cfg.MaxInflight), tokens: map[string]tokenEntry{}}
}

// WatchDepth refreshes the cached global queue depth until ctx ends.
func (s *Server) WatchDepth(ctx context.Context) {
	t := time.NewTicker(s.cfg.DepthEvery)
	defer t.Stop()
	for {
		if n, err := s.store.QueueDepth(ctx); err == nil {
			s.depth.Store(int64(n))
			telemetry.QueueDepth.Set(float64(n))
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("POST /v1/jobs", s.timed("submit", s.submit))
	mux.Handle("GET /v1/jobs/{id}", s.timed("get", s.get))
	mux.Handle("DELETE /v1/jobs/{id}", s.timed("cancel", s.cancel))
	return mux
}

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) WriteHeader(code int) {
	w.code = code
	w.ResponseWriter.WriteHeader(code)
}

func (s *Server) timed(route string, h http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, code: 200}
		h(sw, r)
		telemetry.APIRequests.WithLabelValues(route, strconv.Itoa(sw.code)).Observe(time.Since(start).Seconds())
	})
}

type errorBody struct {
	Error string `json:"error"`
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func shed(w http.ResponseWriter, reason string, retry time.Duration) {
	telemetry.Shed.WithLabelValues(reason).Inc()
	w.Header().Set("Retry-After", strconv.Itoa(int(retry.Seconds()+0.999)))
	writeJSON(w, http.StatusTooManyRequests, errorBody{reason})
}

// acquire takes an inflight slot without waiting. With backpressure off it
// waits, which is exactly the behaviour the negative control measures.
func (s *Server) acquire(w http.ResponseWriter, r *http.Request) bool {
	if !s.cfg.Backpressure {
		select {
		case s.slots <- struct{}{}:
			return true
		case <-r.Context().Done():
			return false
		}
	}
	select {
	case s.slots <- struct{}{}:
		return true
	default:
		shed(w, "overloaded", time.Second)
		return false
	}
}

func (s *Server) release() { <-s.slots }

func (s *Server) tenant(w http.ResponseWriter, r *http.Request) (store.Tenant, bool) {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || tok == "" {
		writeJSON(w, http.StatusUnauthorized, errorBody{"missing bearer token"})
		return store.Tenant{}, false
	}
	sum := sha256.Sum256([]byte(tok))
	key := hex.EncodeToString(sum[:])
	s.mu.Lock()
	e, hit := s.tokens[key]
	s.mu.Unlock()
	if hit && time.Now().Before(e.until) {
		return e.tenant, true
	}
	t, err := s.store.TenantByToken(r.Context(), key)
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, http.StatusUnauthorized, errorBody{"unknown token"})
		return store.Tenant{}, false
	}
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, errorBody{"tenant lookup failed"})
		return store.Tenant{}, false
	}
	s.mu.Lock()
	s.tokens[key] = tokenEntry{t, time.Now().Add(30 * time.Second)}
	s.mu.Unlock()
	return t, true
}

type JobView struct {
	ID         string          `json:"id"`
	Tenant     string          `json:"tenant"`
	State      lifecycle.State `json:"state"`
	Reason     string          `json:"reason,omitempty"`
	Attempt    int             `json:"attempt"`
	Object     string          `json:"object,omitempty"`
	Namespace  string          `json:"namespace"`
	Submitted  time.Time       `json:"submitted_at"`
	Admitted   *time.Time      `json:"admitted_at,omitempty"`
	Running    *time.Time      `json:"running_at,omitempty"`
	Finished   *time.Time      `json:"finished_at,omitempty"`
	Idempotent bool            `json:"idempotent_replay,omitempty"`
}

func view(j store.Job) JobView {
	v := JobView{ID: j.ID, Tenant: j.TenantID, State: j.State, Reason: j.StatusReason, Attempt: j.Attempt,
		Namespace: j.Namespace, Submitted: j.SubmittedAt, Admitted: j.AdmittedAt, Running: j.RunningAt, Finished: j.FinishedAt}
	if j.ObjectName != nil {
		v.Object = *j.ObjectName
	}
	return v
}

func (s *Server) submit(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Backpressure && s.depth.Load() >= int64(s.cfg.MaxQueued) {
		shed(w, "queue_full", 2*time.Second)
		return
	}
	if !s.acquire(w, r) {
		return
	}
	defer s.release()
	t, ok := s.tenant(w, r)
	if !ok {
		return
	}
	var sp spec.Spec
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&sp); err != nil {
		writeJSON(w, http.StatusBadRequest, errorBody{"malformed spec: " + err.Error()})
		return
	}
	sp.Normalize()
	if err := sp.Validate(); err != nil {
		writeJSON(w, http.StatusBadRequest, errorBody{err.Error()})
		return
	}
	j, created, err := s.store.Submit(r.Context(), t.ID, sp)
	switch {
	case errors.Is(err, store.ErrQueueFull):
		shed(w, "tenant_queue_full", 2*time.Second)
	case errors.Is(err, store.ErrConflict):
		writeJSON(w, http.StatusConflict, errorBody{err.Error()})
	case err != nil:
		writeJSON(w, http.StatusServiceUnavailable, errorBody{"submit failed"})
	case created:
		writeJSON(w, http.StatusCreated, view(j))
	default:
		v := view(j)
		v.Idempotent = true
		writeJSON(w, http.StatusOK, v)
	}
}

func (s *Server) owned(w http.ResponseWriter, r *http.Request) (store.Job, bool) {
	if !s.acquire(w, r) {
		return store.Job{}, false
	}
	defer s.release()
	t, ok := s.tenant(w, r)
	if !ok {
		return store.Job{}, false
	}
	j, err := s.store.Job(r.Context(), r.PathValue("id"))
	// Another tenant's job is reported as missing, not forbidden, so ids
	// cannot be probed across tenants.
	if errors.Is(err, store.ErrNotFound) || (err == nil && j.TenantID != t.ID) {
		writeJSON(w, http.StatusNotFound, errorBody{"no such job"})
		return store.Job{}, false
	}
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, errorBody{"lookup failed"})
		return store.Job{}, false
	}
	return j, true
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	if j, ok := s.owned(w, r); ok {
		writeJSON(w, http.StatusOK, view(j))
	}
}

func (s *Server) cancel(w http.ResponseWriter, r *http.Request) {
	j, ok := s.owned(w, r)
	if !ok {
		return
	}
	if j.State.Terminal() {
		writeJSON(w, http.StatusOK, view(j))
		return
	}
	_, err := s.store.Apply(r.Context(), lifecycle.DefaultPolicy, store.APIAuthority,
		store.Move{JobID: j.ID, From: j.State, Attempt: j.Attempt, Event: lifecycle.Cancel, Reason: "cancelled by tenant"}, j.MaxAttempts)
	if errors.Is(err, store.ErrStale) {
		writeJSON(w, http.StatusConflict, errorBody{"job moved while cancelling; retry"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, errorBody{"cancel failed"})
		return
	}
	j, _ = s.store.Job(r.Context(), j.ID)
	writeJSON(w, http.StatusOK, view(j))
}
