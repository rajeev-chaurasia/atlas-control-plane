// Package api is the tenant-facing surface, over HTTP and gRPC. Its job under saturation is
// to say no quickly: a request that cannot be queued is refused with 429 and
// a Retry-After before it costs the database anything, so the latency of the
// requests that are accepted stays bounded.
package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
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

// Outcome errors are transport neutral; http.go and grpc.go map them to
// status codes.
type ShedError struct {
	Reason string
	Retry  time.Duration
}

func (e *ShedError) Error() string { return "shed: " + e.Reason }

var (
	ErrUnauthenticated = errors.New("missing or unknown bearer token")
	ErrNotFound        = errors.New("no such job")
	ErrUnavailable     = errors.New("temporarily unavailable")
	ErrMoved           = errors.New("job moved while cancelling; retry")
)

func shed(reason string, retry time.Duration) error {
	telemetry.Shed.WithLabelValues(reason).Inc()
	return &ShedError{reason, retry}
}

// acquire takes an inflight slot without waiting. With backpressure off it
// waits, which is exactly the behaviour the negative control measures.
func (s *Server) acquire(ctx context.Context) error {
	if !s.cfg.Backpressure {
		select {
		case s.slots <- struct{}{}:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	select {
	case s.slots <- struct{}{}:
		return nil
	default:
		return shed("overloaded", time.Second)
	}
}

func (s *Server) release() { <-s.slots }

func (s *Server) tenant(ctx context.Context, token string) (store.Tenant, error) {
	if token == "" {
		return store.Tenant{}, ErrUnauthenticated
	}
	sum := sha256.Sum256([]byte(token))
	key := hex.EncodeToString(sum[:])
	s.mu.Lock()
	e, hit := s.tokens[key]
	s.mu.Unlock()
	if hit && time.Now().Before(e.until) {
		return e.tenant, nil
	}
	t, err := s.store.TenantByToken(ctx, key)
	if errors.Is(err, store.ErrNotFound) {
		return store.Tenant{}, ErrUnauthenticated
	}
	if err != nil {
		return store.Tenant{}, ErrUnavailable
	}
	s.mu.Lock()
	s.tokens[key] = tokenEntry{t, time.Now().Add(30 * time.Second)}
	s.mu.Unlock()
	return t, nil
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

// Submit records a job for the token's tenant. A replay of an accepted job
// returns that job with Idempotent set. Spec errors wrap spec.ErrInvalid and
// key reuse returns store.ErrConflict.
func (s *Server) Submit(ctx context.Context, token string, sp spec.Spec) (JobView, error) {
	if s.cfg.Backpressure && s.depth.Load() >= int64(s.cfg.MaxQueued) {
		return JobView{}, shed("queue_full", 2*time.Second)
	}
	if err := s.acquire(ctx); err != nil {
		return JobView{}, err
	}
	defer s.release()
	t, err := s.tenant(ctx, token)
	if err != nil {
		return JobView{}, err
	}
	sp.Normalize()
	if err := sp.Validate(); err != nil {
		return JobView{}, err
	}
	j, created, err := s.store.Submit(ctx, t.ID, sp)
	switch {
	case errors.Is(err, store.ErrQueueFull):
		return JobView{}, shed("tenant_queue_full", 2*time.Second)
	case errors.Is(err, store.ErrConflict):
		return JobView{}, err
	case err != nil:
		return JobView{}, ErrUnavailable
	}
	v := view(j)
	v.Idempotent = !created
	return v, nil
}

func (s *Server) owned(ctx context.Context, token, id string) (store.Job, error) {
	if err := s.acquire(ctx); err != nil {
		return store.Job{}, err
	}
	defer s.release()
	t, err := s.tenant(ctx, token)
	if err != nil {
		return store.Job{}, err
	}
	j, err := s.store.Job(ctx, id)
	// Another tenant's job is reported as missing, not forbidden, so ids
	// cannot be probed across tenants.
	if errors.Is(err, store.ErrNotFound) || (err == nil && j.TenantID != t.ID) {
		return store.Job{}, ErrNotFound
	}
	if err != nil {
		return store.Job{}, ErrUnavailable
	}
	return j, nil
}

func (s *Server) Get(ctx context.Context, token, id string) (JobView, error) {
	j, err := s.owned(ctx, token, id)
	if err != nil {
		return JobView{}, err
	}
	return view(j), nil
}

func (s *Server) Cancel(ctx context.Context, token, id string) (JobView, error) {
	j, err := s.owned(ctx, token, id)
	if err != nil {
		return JobView{}, err
	}
	if j.State.Terminal() {
		return view(j), nil
	}
	_, err = s.store.Apply(ctx, lifecycle.DefaultPolicy, store.APIAuthority,
		store.Move{JobID: j.ID, From: j.State, Attempt: j.Attempt, Event: lifecycle.Cancel, Reason: "cancelled by tenant"}, j.MaxAttempts)
	if errors.Is(err, store.ErrStale) {
		return JobView{}, ErrMoved
	}
	if err != nil {
		return JobView{}, ErrUnavailable
	}
	j, err = s.store.Job(ctx, j.ID)
	if err != nil {
		return JobView{}, ErrUnavailable
	}
	return view(j), nil
}
