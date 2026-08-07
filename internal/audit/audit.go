// Package audit checks ownership after the fact, from the two records that
// matter: the objects actually in the cluster, and the ledger in Postgres. It
// shares no code with the reconciler's write path, so a bug there cannot hide
// itself here.
package audit

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// Kind names one way ownership can be violated. Each is counted separately
// so that a report of zero is zero of every kind, not a sum that hides one.
type Kind string

const (
	Orphan          Kind = "orphan_object"           // no job in Postgres owns it
	CrossTenant     Kind = "cross_tenant_object"     // lives outside its job's tenant namespace
	Unclaimed       Kind = "unclaimed_object"        // no attempt claim recorded before it was written
	StaleFence      Kind = "stale_fence_object"      // its fence is older than the newest claim for it
	UnrecordedFence Kind = "unrecorded_fence_object" // its fence is newer than any claim recorded
	DuplicateLive   Kind = "duplicate_live_attempt"  // more than one unfinished workload for one job
	LedgerBroken    Kind = "ledger_chain_broken"     // a transition does not start where the last ended
	TerminalTwice   Kind = "terminal_twice"          // more than one terminal transition for a job
	QuotaExceeded   Kind = "tenant_gpu_quota_exceeded"
	BudgetExceeded  Kind = "tenant_concurrency_exceeded"
	StaleLeaseMove  Kind = "move_under_superseded_fence"
)

var AllKinds = []Kind{Orphan, CrossTenant, Unclaimed, StaleFence, UnrecordedFence, DuplicateLive, LedgerBroken, TerminalTwice, QuotaExceeded, BudgetExceeded, StaleLeaseMove}

type Finding struct {
	Kind   Kind   `json:"kind"`
	Detail string `json:"detail"`
}

type Report struct {
	At          time.Time      `json:"at"`
	Objects     int            `json:"objects"`
	Jobs        int            `json:"jobs"`
	Tenants     int            `json:"tenants"`
	Transitions int            `json:"transitions"`
	Counts      map[Kind]int   `json:"violations"`
	Total       int            `json:"total_violations"`
	States      map[string]int `json:"jobs_by_state"`
	Findings    []Finding      `json:"findings"`
}

func (r *Report) add(k Kind, format string, a ...any) {
	r.Counts[k]++
	r.Total++
	if len(r.Findings) < 200 {
		r.Findings = append(r.Findings, Finding{k, fmt.Sprintf(format, a...)})
	}
}

type object struct {
	kind, ns, name, job, tenant string
	attempt                     int
	fence                       int64
	finished, deleting          bool
}

func Run(ctx context.Context, pool *pgxpool.Pool, kube kubernetes.Interface) (*Report, error) {
	r := &Report{At: time.Now().UTC(), Counts: map[Kind]int{}, States: map[string]int{}}
	for _, k := range AllKinds {
		r.Counts[k] = 0
	}
	objs, err := listObjects(ctx, kube)
	if err != nil {
		return nil, err
	}
	r.Objects = len(objs)

	type jobRow struct {
		tenant, ns, state string
		attempt           int
	}
	jobs := map[string]jobRow{}
	rows, err := pool.Query(ctx, `SELECT s.id, s.tenant_id, t.namespace, s.state, s.attempt FROM specs s JOIN tenants t ON t.id = s.tenant_id`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var id string
		var j jobRow
		if err := rows.Scan(&id, &j.tenant, &j.ns, &j.state, &j.attempt); err != nil {
			return nil, err
		}
		jobs[id] = j
		r.States[j.state]++
	}
	rows.Close()
	r.Jobs = len(jobs)

	claims := map[string]struct {
		name  string
		fence int64
	}{}
	rows, err = pool.Query(ctx, `SELECT spec_id, attempt, object_name, fence FROM attempts`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var id, name string
		var attempt int
		var f int64
		if err := rows.Scan(&id, &attempt, &name, &f); err != nil {
			return nil, err
		}
		claims[id+"/"+strconv.Itoa(attempt)] = struct {
			name  string
			fence int64
		}{name, f}
	}
	rows.Close()

	live := map[string][]string{}
	for _, o := range objs {
		j, ok := jobs[o.job]
		if !ok {
			r.add(Orphan, "%s %s/%s names job %q", o.kind, o.ns, o.name, o.job)
			continue
		}
		if o.ns != j.ns || o.tenant != j.tenant {
			r.add(CrossTenant, "%s %s/%s belongs to tenant %s in %s", o.kind, o.ns, o.name, j.tenant, j.ns)
		}
		c, ok := claims[o.job+"/"+strconv.Itoa(o.attempt)]
		switch {
		case !ok || c.name != o.name:
			r.add(Unclaimed, "%s %s/%s attempt %d has no claim", o.kind, o.ns, o.name, o.attempt)
		case o.fence < c.fence:
			r.add(StaleFence, "%s %s/%s fence %d, claim %d", o.kind, o.ns, o.name, o.fence, c.fence)
		case o.fence > c.fence:
			r.add(UnrecordedFence, "%s %s/%s fence %d, claim %d", o.kind, o.ns, o.name, o.fence, c.fence)
		}
		// A Service travels with its Deployment; count workloads only.
		if o.kind != "Service" && !o.finished && !o.deleting {
			live[o.job] = append(live[o.job], o.name)
		}
	}
	for job, names := range live {
		if len(names) > 1 {
			sort.Strings(names)
			r.add(DuplicateLive, "job %s has %d unfinished workloads: %v", job, len(names), names)
		}
	}

	if err := ledger(ctx, pool, r); err != nil {
		return nil, err
	}
	if err := budgets(ctx, pool, r); err != nil {
		return nil, err
	}
	var tenants int
	pool.QueryRow(ctx, `SELECT count(*) FROM tenants`).Scan(&tenants)
	r.Tenants = tenants
	return r, nil
}

func listObjects(ctx context.Context, kube kubernetes.Interface) ([]object, error) {
	opts := metav1.ListOptions{LabelSelector: "atlas.dev/managed=true"}
	var out []object
	conv := func(kind string, m metav1.ObjectMeta, finished bool) object {
		a, _ := strconv.Atoi(m.Labels["atlas.dev/attempt"])
		f, _ := strconv.ParseInt(m.Annotations["atlas.dev/fence"], 10, 64)
		return object{kind: kind, ns: m.Namespace, name: m.Name, job: m.Labels["atlas.dev/job"], tenant: m.Labels["atlas.dev/tenant"],
			attempt: a, fence: f, finished: finished, deleting: m.DeletionTimestamp != nil}
	}
	jobs, err := kube.BatchV1().Jobs("").List(ctx, opts)
	if err != nil {
		return nil, err
	}
	for _, j := range jobs.Items {
		fin := false
		for _, c := range j.Status.Conditions {
			if (c.Type == "Complete" || c.Type == "Failed") && c.Status == "True" {
				fin = true
			}
		}
		out = append(out, conv("Job", j.ObjectMeta, fin))
	}
	deps, err := kube.AppsV1().Deployments("").List(ctx, opts)
	if err != nil {
		return nil, err
	}
	for _, d := range deps.Items {
		out = append(out, conv("Deployment", d.ObjectMeta, false))
	}
	svcs, err := kube.CoreV1().Services("").List(ctx, opts)
	if err != nil {
		return nil, err
	}
	for _, s := range svcs.Items {
		out = append(out, conv("Service", s.ObjectMeta, false))
	}
	return out, nil
}

// ledger checks every job's transitions form one unbroken chain from QUEUED
// with at most one terminal move, and that no move was made under a fence
// older than one already used on the same lease before it.
func ledger(ctx context.Context, pool *pgxpool.Pool, r *Report) error {
	rows, err := pool.Query(ctx, `SELECT spec_id, from_state, to_state, lease, fence, id FROM transitions ORDER BY spec_id, id`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var cur, last string
	terminal := 0
	for rows.Next() {
		var id, from, to, lease string
		var fence, seq int64
		if err := rows.Scan(&id, &from, &to, &lease, &fence, &seq); err != nil {
			return err
		}
		r.Transitions++
		if id != cur {
			cur, last, terminal = id, "QUEUED", 0
		}
		if from != last {
			r.add(LedgerBroken, "job %s move %d starts at %s after %s", id, seq, from, last)
		}
		if to == "SUCCEEDED" || to == "FAILED" || to == "CANCELLED" {
			terminal++
			if terminal == 2 {
				r.add(TerminalTwice, "job %s", id)
			}
		}
		last = to
	}
	if err := rows.Err(); err != nil {
		return err
	}
	// A move under a fence lower than one the same lease had already used,
	// committed after it, means a stale holder wrote after a takeover.
	var n int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM (
		       SELECT fence, max(fence) OVER (PARTITION BY lease ORDER BY id
		                  ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS seen
		         FROM transitions WHERE lease <> 'api') t
		 WHERE t.fence < t.seen`).Scan(&n); err != nil {
		return err
	}
	for i := 0; i < n; i++ {
		r.add(StaleLeaseMove, "a move recorded under a fence already superseded on its lease")
	}
	return nil
}

// budgets replays each tenant's holdings through time from the ledger and
// checks that admission never put a tenant over its GPU quota or its
// concurrency budget.
func budgets(ctx context.Context, pool *pgxpool.Pool, r *Report) error {
	rows, err := pool.Query(ctx, `
		SELECT s.tenant_id, s.gpus, t.from_state, t.to_state, tn.gpu_quota, tn.max_concurrent
		  FROM transitions t JOIN specs s ON s.id = t.spec_id JOIN tenants tn ON tn.id = s.tenant_id
		 ORDER BY t.at, t.id`)
	if err != nil {
		return err
	}
	defer rows.Close()
	type hold struct{ jobs, gpus int }
	held := map[string]*hold{}
	holds := func(s string) bool { return s == "ADMITTED" || s == "RUNNING" }
	reported := map[string]bool{}
	for rows.Next() {
		var tenant, from, to string
		var gpus, quota, conc int
		if err := rows.Scan(&tenant, &gpus, &from, &to, &quota, &conc); err != nil {
			return err
		}
		h := held[tenant]
		if h == nil {
			h = &hold{}
			held[tenant] = h
		}
		switch {
		case !holds(from) && holds(to):
			h.jobs++
			h.gpus += gpus
		case holds(from) && !holds(to):
			h.jobs--
			h.gpus -= gpus
		}
		if h.gpus > quota && !reported[tenant+"g"] {
			reported[tenant+"g"] = true
			r.add(QuotaExceeded, "tenant %s held %d GPUs, quota %d", tenant, h.gpus, quota)
		}
		if h.jobs > conc && !reported[tenant+"c"] {
			reported[tenant+"c"] = true
			r.add(BudgetExceeded, "tenant %s held %d jobs, budget %d", tenant, h.jobs, conc)
		}
	}
	return rows.Err()
}
