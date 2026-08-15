// Package store keeps tenants, jobs, their attempts and the lifecycle ledger
// in Postgres. Every state change is conditional on the state it was decided
// from and, for controllers, on the fence of the lease they act under, in the
// same statement, so a decision made on stale information changes nothing.
package store

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/base32"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/fencemode"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lifecycle"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/spec"
)

//go:embed schema.sql
var schema string

var (
	ErrNotFound  = errors.New("not found")
	ErrConflict  = errors.New("idempotency key already used for a different spec")
	ErrQueueFull = errors.New("tenant queue is full")
	// ErrStale means the move was not applied: the job had already moved on,
	// or the caller's fence is no longer the lease's current fence.
	ErrStale = errors.New("stale: state or fence moved")
)

func Open(ctx context.Context, url string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	return pgxpool.NewWithConfig(ctx, cfg)
}

// Migrate is serialized with an advisory lock: CREATE TABLE IF NOT EXISTS is
// not safe against itself when several replicas start in the same instant.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(7311)`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, schema); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Reset empties every table. Tests only.
func Reset(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `TRUNCATE transitions, attempts, specs, tenants, leases RESTART IDENTITY`)
	return err
}

type Store struct{ Pool *pgxpool.Pool }

type Tenant struct {
	ID            string
	Namespace     string
	Weight        int
	MaxConcurrent int
	GPUQuota      int
	MaxQueued     int
	TokenSHA256   string
}

func (s *Store) UpsertTenant(ctx context.Context, t Tenant) error {
	_, err := s.Pool.Exec(ctx, `
		INSERT INTO tenants (id, namespace, weight, max_concurrent, gpu_quota, max_queued, token_sha256)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (id) DO UPDATE SET
		    weight = EXCLUDED.weight, max_concurrent = EXCLUDED.max_concurrent,
		    gpu_quota = EXCLUDED.gpu_quota, max_queued = EXCLUDED.max_queued,
		    token_sha256 = EXCLUDED.token_sha256`,
		t.ID, t.Namespace, t.Weight, t.MaxConcurrent, t.GPUQuota, t.MaxQueued, t.TokenSHA256)
	return err
}

const tenantCols = `id, namespace, weight, max_concurrent, gpu_quota, max_queued, token_sha256`

func scanTenant(row pgx.Row) (Tenant, error) {
	var t Tenant
	err := row.Scan(&t.ID, &t.Namespace, &t.Weight, &t.MaxConcurrent, &t.GPUQuota, &t.MaxQueued, &t.TokenSHA256)
	if errors.Is(err, pgx.ErrNoRows) {
		return t, ErrNotFound
	}
	return t, err
}

func (s *Store) TenantByToken(ctx context.Context, tokenSHA256 string) (Tenant, error) {
	return scanTenant(s.Pool.QueryRow(ctx, `SELECT `+tenantCols+` FROM tenants WHERE token_sha256 = $1`, tokenSHA256))
}

func (s *Store) Tenants(ctx context.Context) ([]Tenant, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+tenantCols+` FROM tenants ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Tenant
	for rows.Next() {
		t, err := scanTenant(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

type Job struct {
	ID           string
	TenantID     string
	Namespace    string
	Spec         spec.Spec
	Digest       string
	State        lifecycle.State
	StatusReason string
	Attempt      int
	MaxAttempts  int
	Shard        int
	AdmitFence   *int64
	ObjectFence  *int64
	ObjectName   *string
	NotBefore    time.Time
	SubmittedAt  time.Time
	AdmittedAt   *time.Time
	RunningAt    *time.Time
	FinishedAt   *time.Time
}

const jobCols = `s.id, s.tenant_id, t.namespace, s.spec, s.spec_sha256, s.state, s.status_reason,
	s.attempt, s.max_attempts, s.shard, s.admit_fence, s.object_fence, s.object_name,
	s.not_before, s.submitted_at, s.admitted_at, s.running_at, s.finished_at`

func scanJob(row pgx.Row) (Job, error) {
	var j Job
	var raw []byte
	err := row.Scan(&j.ID, &j.TenantID, &j.Namespace, &raw, &j.Digest, &j.State, &j.StatusReason,
		&j.Attempt, &j.MaxAttempts, &j.Shard, &j.AdmitFence, &j.ObjectFence, &j.ObjectName,
		&j.NotBefore, &j.SubmittedAt, &j.AdmittedAt, &j.RunningAt, &j.FinishedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return j, ErrNotFound
	}
	if err != nil {
		return j, err
	}
	return j, json.Unmarshal(raw, &j.Spec)
}

// NewID is time ordered, so ids sort roughly by submission, and lowercase, so
// a suffix of it can go into a Kubernetes object name.
func NewID() string {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], uint64(time.Now().UnixMilli())<<16)
	if _, err := rand.Read(b[6:]); err != nil {
		panic(err)
	}
	return strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(b[:]))
}

// Submit records a job, or returns the one already recorded under the same
// tenant and idempotency key. created is false for a repeat. A repeat with a
// different spec is a conflict, not a silent second job.
//
// The queue bound is checked in the same statement as the insert, but under
// read committed two concurrent submits can both see room for one. The bound
// can therefore be exceeded by at most the number of in-flight submissions for
// that tenant, which the API's own concurrency limit keeps small.
func (s *Store) Submit(ctx context.Context, tenantID string, sp spec.Spec) (Job, bool, error) {
	body, err := json.Marshal(sp)
	if err != nil {
		return Job{}, false, err
	}
	digest := sp.Digest()
	id := NewID()
	tag, err := s.Pool.Exec(ctx, `
		INSERT INTO specs (id, tenant_id, idempotency_key, kind, spec, spec_sha256,
		                   priority_rank, gpus, shard, max_attempts)
		SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10
		  FROM tenants t
		 WHERE t.id = $2
		   AND (SELECT count(*) FROM specs q WHERE q.tenant_id = $2 AND q.state = 'QUEUED') < t.max_queued
		ON CONFLICT (tenant_id, idempotency_key) DO NOTHING`,
		id, tenantID, sp.IdempotencyKey, string(sp.Kind), body, digest,
		sp.Priority.Rank(), sp.TotalGPUs(), spec.ShardOf(tenantID), sp.MaxAttempts)
	if err != nil {
		return Job{}, false, err
	}
	created := tag.RowsAffected() == 1
	j, err := scanJob(s.Pool.QueryRow(ctx, `SELECT `+jobCols+` FROM specs s JOIN tenants t ON t.id = s.tenant_id
		WHERE s.tenant_id = $1 AND s.idempotency_key = $2`, tenantID, sp.IdempotencyKey))
	if errors.Is(err, ErrNotFound) {
		// Nothing inserted and nothing there: the queue bound refused it.
		return Job{}, false, ErrQueueFull
	}
	if err != nil {
		return Job{}, false, err
	}
	if !created && j.Digest != digest {
		return j, false, ErrConflict
	}
	return j, created, nil
}

func (s *Store) Job(ctx context.Context, id string) (Job, error) {
	return scanJob(s.Pool.QueryRow(ctx, `SELECT `+jobCols+` FROM specs s JOIN tenants t ON t.id = s.tenant_id WHERE s.id = $1`, id))
}

func (s *Store) Jobs(ctx context.Context, where string, args ...any) ([]Job, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+jobCols+` FROM specs s JOIN tenants t ON t.id = s.tenant_id WHERE `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// Authority is who is making a move: the lease it holds and that lease's
// fence. The API cancelling on a tenant's behalf holds no lease and uses
// APIAuthority, which the store accepts for cancellation only.
type Authority struct {
	Lease  string
	Fence  int64
	Holder string
}

var APIAuthority = Authority{Lease: "api", Holder: "api"}

type Move struct {
	JobID   string
	From    lifecycle.State
	Attempt int
	Event   lifecycle.Event
	Reason  string
	// Jitter feeds the retry backoff, see lifecycle.Policy.Next.
	Jitter float64
}

// Apply decides the move with the lifecycle policy and applies it only if the
// job is still in From at Attempt and the authority's fence is still current.
// The lease row is read FOR SHARE, so a takeover that commits while this runs
// waits for it, and a move that starts after a takeover sees the new fence and
// changes nothing.
func (s *Store) Apply(ctx context.Context, p lifecycle.Policy, a Authority, m Move, maxAttempts int) (lifecycle.Decision, error) {
	d, err := p.Next(m.From, m.Event, m.Attempt, maxAttempts, m.Jitter)
	if err != nil {
		return d, err
	}
	if a == APIAuthority && m.Event != lifecycle.Cancel {
		return d, fmt.Errorf("the api may only cancel, not %s", m.Event)
	}

	set := []string{"state = $4", "status_reason = $5", "updated_at = clock_timestamp()"}
	switch d.To {
	case lifecycle.Admitted:
		set = append(set, "admitted_at = clock_timestamp()", "admit_fence = $3")
	case lifecycle.Running:
		set = append(set, "running_at = clock_timestamp()")
	case lifecycle.Queued:
		set = append(set,
			fmt.Sprintf("attempt = %d", d.NextAttempt),
			fmt.Sprintf("not_before = clock_timestamp() + make_interval(secs => %f)", d.Backoff.Seconds()),
			"admit_fence = NULL", "object_fence = NULL", "object_name = NULL",
			"admitted_at = NULL", "running_at = NULL")
	case lifecycle.Succeeded, lifecycle.Failed, lifecycle.Cancelled:
		set = append(set, "finished_at = clock_timestamp()")
	}

	fenceCheck := `EXISTS (SELECT 1 FROM leases l WHERE l.name = $6 AND l.fence = $3 AND l.holder IS NOT NULL FOR SHARE)`
	if !fencemode.Enforced {
		fenceCheck = `$6::text IS NOT NULL AND $3::bigint IS NOT NULL`
	}
	if a == APIAuthority {
		fenceCheck = `$6 = 'api' AND $3 = 0`
	}

	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return d, err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `
		UPDATE specs SET `+strings.Join(set, ", ")+`
		 WHERE id = $1 AND state = $2 AND attempt = $7 AND `+fenceCheck,
		m.JobID, string(m.From), a.Fence, string(d.To), m.Reason, a.Lease, m.Attempt)
	if err != nil {
		return d, err
	}
	if tag.RowsAffected() != 1 {
		return d, ErrStale
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO transitions (spec_id, attempt, from_state, to_state, lease, fence, holder, reason)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		m.JobID, m.Attempt, string(m.From), string(d.To), a.Lease, a.Fence, a.Holder, m.Reason); err != nil {
		return d, err
	}
	return d, tx.Commit(ctx)
}

// ClaimObject records, before the workload object is written, which object
// the current attempt owns and under which fence. A controller that takes
// over a shard claims again with its own fence and then adopts the object, so
// the recorded fence is always the newest one to have touched it.
func (s *Store) ClaimObject(ctx context.Context, a Authority, jobID string, attempt int, name string) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	fenceCheck := `EXISTS (SELECT 1 FROM leases l WHERE l.name = $5 AND l.fence = $4 AND l.holder IS NOT NULL FOR SHARE)`
	if !fencemode.Enforced {
		fenceCheck = `$5::text IS NOT NULL AND $4::bigint IS NOT NULL`
	}
	tag, err := tx.Exec(ctx, `
		UPDATE specs SET object_name = $3, object_fence = $4, updated_at = clock_timestamp()
		 WHERE id = $1 AND attempt = $2 AND state IN ('ADMITTED', 'RUNNING')
		   AND (object_name IS NULL OR object_name = $3)
		   AND `+fenceCheck,
		jobID, attempt, name, a.Fence, a.Lease)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrStale
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO attempts (spec_id, attempt, object_name, lease, fence, holder)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (spec_id, attempt) DO UPDATE SET fence = EXCLUDED.fence, holder = EXCLUDED.holder,
		    lease = EXCLUDED.lease, claimed_at = clock_timestamp()
		 WHERE attempts.object_name = EXCLUDED.object_name AND (attempts.fence <= EXCLUDED.fence OR NOT $7)`,
		jobID, attempt, name, a.Lease, a.Fence, a.Holder, fencemode.Enforced); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// IsUniqueViolation lets callers tell a lost race on an insert from a failure.
func IsUniqueViolation(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "23505"
}
