package store

import (
	"context"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/admission"
)

// QueuedJob carries what the admitter needs to apply a decision without
// reading the job again.
type QueuedJob struct {
	admission.Candidate
	Attempt     int
	MaxAttempts int
}

type Snapshot struct {
	Tenants  []admission.Tenant
	Queued   map[string]QueuedJob
	HeldJobs int
	HeldGPUs int
}

// Snapshot reads every tenant's holdings and the first perTenant eligible
// jobs of each tenant. Bounding per tenant keeps one tenant's deep backlog
// from making every admission round slower for everyone.
func (s *Store) Snapshot(ctx context.Context, perTenant int) (Snapshot, error) {
	snap := Snapshot{Queued: map[string]QueuedJob{}}
	rows, err := s.Pool.Query(ctx, `
		SELECT t.id, t.weight, t.max_concurrent, t.gpu_quota,
		       coalesce(h.jobs, 0), coalesce(h.gpus, 0)
		  FROM tenants t
		  LEFT JOIN (SELECT tenant_id, count(*) AS jobs, sum(gpus) AS gpus
		               FROM specs WHERE state IN ('ADMITTED', 'RUNNING')
		              GROUP BY tenant_id) h ON h.tenant_id = t.id`)
	if err != nil {
		return snap, err
	}
	for rows.Next() {
		var t admission.Tenant
		if err := rows.Scan(&t.ID, &t.Weight, &t.MaxConcurrent, &t.GPUQuota, &t.HeldJobs, &t.HeldGPUs); err != nil {
			rows.Close()
			return snap, err
		}
		snap.Tenants = append(snap.Tenants, t)
		snap.HeldJobs += t.HeldJobs
		snap.HeldGPUs += t.HeldGPUs
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return snap, err
	}

	rows, err = s.Pool.Query(ctx, `
		SELECT q.id, q.tenant_id, q.priority_rank, q.gpus, q.submitted_at, q.attempt, q.max_attempts
		  FROM tenants t
		 CROSS JOIN LATERAL (
		       SELECT id, tenant_id, priority_rank, gpus, submitted_at, attempt, max_attempts
		         FROM specs
		        WHERE tenant_id = t.id AND state = 'QUEUED' AND not_before <= clock_timestamp()
		        ORDER BY priority_rank, submitted_at
		        LIMIT $1) q`, perTenant)
	if err != nil {
		return snap, err
	}
	defer rows.Close()
	for rows.Next() {
		var q QueuedJob
		if err := rows.Scan(&q.ID, &q.Tenant, &q.Rank, &q.GPUs, &q.SubmittedAt, &q.Attempt, &q.MaxAttempts); err != nil {
			return snap, err
		}
		snap.Queued[q.ID] = q
	}
	return snap, rows.Err()
}

// QueueDepth is the number of queued jobs across all tenants, which the API
// sheds load against.
func (s *Store) QueueDepth(ctx context.Context) (int, error) {
	var n int
	err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM specs WHERE state = 'QUEUED'`).Scan(&n)
	return n, err
}
