// Package audit checks ownership after the fact, from the two records that
// matter: the objects Atlas wrote to the cluster, recorded as they were
// written and listed at the end, and the ledger in Postgres. It
// shares no code with the reconciler's write path, so a bug there cannot hide
// itself here.
package audit

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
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
	DuplicateLive   Kind = "duplicate_live_attempt"  // more than one unfinished workload for one job at once
	LedgerBroken    Kind = "ledger_chain_broken"     // a transition does not start where the last ended
	TerminalTwice   Kind = "terminal_twice"          // more than one terminal transition for a job
	QuotaExceeded   Kind = "tenant_gpu_quota_exceeded"
	BudgetExceeded  Kind = "tenant_concurrency_exceeded"
	StaleLeaseMove  Kind = "move_under_superseded_fence"
	// Written under a fence lower than one its shard's fence ConfigMap had
	// already been raised to: a write by a controller that had lost the
	// shard. Judged from the recording alone, not from anything Atlas wrote
	// to Postgres.
	SupersededWrite Kind = "write_under_superseded_fence"
)

var AllKinds = []Kind{Orphan, CrossTenant, Unclaimed, StaleFence, UnrecordedFence, DuplicateLive, LedgerBroken, TerminalTwice, QuotaExceeded, BudgetExceeded, StaleLeaseMove, SupersededWrite}

type Finding struct {
	Kind   Kind   `json:"kind"`
	Detail string `json:"detail"`
}

type Report struct {
	At          time.Time `json:"at"`
	Objects     int       `json:"objects"`
	Jobs        int       `json:"jobs"`
	Tenants     int       `json:"tenants"`
	Transitions int       `json:"transitions"`
	// Recorded is set when the objects came from a recording of the whole
	// run as well as a final listing. Gaps count watches that restarted from
	// a fresh listing, during which an object could have come and gone unseen.
	Recorded       bool           `json:"recorded"`
	RecordedEvents int            `json:"recorded_events"`
	RecordingGaps  int            `json:"recording_gaps"`
	Counts         map[Kind]int   `json:"violations"`
	Total          int            `json:"total_violations"`
	States         map[string]int `json:"jobs_by_state"`
	Findings       []Finding      `json:"findings"`
}

func (r *Report) add(k Kind, format string, a ...any) {
	r.Counts[k]++
	r.Total++
	if len(r.Findings) < 200 {
		r.Findings = append(r.Findings, Finding{k, fmt.Sprintf(format, a...)})
	}
}

// Run audits the cluster and the ledger. recording, when not nil, is the
// output of Record over the run; each object is then judged by the last
// version of it the recording or the final listing saw, and no job may have
// had two unfinished workloads at any moment of the recording.
func Run(ctx context.Context, pool *pgxpool.Pool, kube kubernetes.Interface, recording io.Reader) (*Report, error) {
	r := &Report{At: time.Now().UTC(), Counts: map[Kind]int{}, States: map[string]int{}}
	for _, k := range AllKinds {
		r.Counts[k] = 0
	}
	latest := map[string]Event{}
	dup := map[string]bool{}
	if recording != nil {
		if err := replay(recording, r, latest, dup); err != nil {
			return nil, err
		}
	}
	listed, err := listObjects(ctx, kube)
	if err != nil {
		return nil, err
	}
	for _, o := range listed {
		latest[o.UID] = o
	}
	uids := make([]string, 0, len(latest))
	for u := range latest {
		uids = append(uids, u)
	}
	sort.Strings(uids)
	r.Objects = len(uids)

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

	for _, u := range uids {
		o := latest[u]
		j, ok := jobs[o.Job]
		if !ok {
			r.add(Orphan, "%s %s/%s names job %q", o.Kind, o.NS, o.Name, o.Job)
			continue
		}
		if o.NS != j.ns || o.Tenant != j.tenant {
			r.add(CrossTenant, "%s %s/%s belongs to tenant %s in %s", o.Kind, o.NS, o.Name, j.tenant, j.ns)
		}
		c, ok := claims[o.Job+"/"+strconv.Itoa(o.Attempt)]
		switch {
		case !ok || c.name != o.Name:
			r.add(Unclaimed, "%s %s/%s attempt %d has no claim", o.Kind, o.NS, o.Name, o.Attempt)
		case o.Fence < c.fence:
			r.add(StaleFence, "%s %s/%s fence %d, claim %d", o.Kind, o.NS, o.Name, o.Fence, c.fence)
		case o.Fence > c.fence:
			r.add(UnrecordedFence, "%s %s/%s fence %d, claim %d", o.Kind, o.NS, o.Name, o.Fence, c.fence)
		}
	}
	// The final listing on its own, for a run audited without a recording.
	live := map[string][]string{}
	for _, o := range listed {
		if o.Kind != "Service" && !o.Finished && !o.Deleting {
			live[o.Job] = append(live[o.Job], o.Name)
		}
	}
	for job, names := range live {
		if len(names) > 1 && !dup[job] {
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

// replay reads a recording into the last version of each object, flags any
// job that had two unfinished workloads at the same moment, and flags any
// object version the controller wrote under a fence its shard had already
// moved past.
func replay(recording io.Reader, r *Report, latest map[string]Event, dup map[string]bool) error {
	r.Recorded = true
	var events []Event
	dec := json.NewDecoder(recording)
	for {
		var e Event
		if err := dec.Decode(&e); err == io.EOF {
			break
		} else if err != nil {
			return fmt.Errorf("recording: %w", err)
		}
		r.RecordedEvents++
		if e.Type == "gap" {
			r.RecordingGaps++
			continue
		}
		events = append(events, e)
	}

	// Every fence a shard was raised to, in etcd order, with the highest so
	// far, so each write can be judged against the fence in force before it.
	type raise struct {
		rv  uint64
		max int64
	}
	raises := map[string][]raise{}
	for _, e := range events {
		if e.Kind == "Fence" {
			raises[e.Shard] = append(raises[e.Shard], raise{rv: e.RV, max: e.Fence})
		}
	}
	for sh, rs := range raises {
		sort.Slice(rs, func(i, j int) bool { return rs[i].rv < rs[j].rv })
		for i := 1; i < len(rs); i++ {
			rs[i].max = max(rs[i].max, rs[i-1].max)
		}
		raises[sh] = rs
	}
	inForce := func(shard string, rv uint64) int64 {
		rs := raises[shard]
		i := sort.Search(len(rs), func(i int) bool { return rs[i].rv >= rv })
		if i == 0 {
			return 0
		}
		return rs[i-1].max
	}

	live := map[string]map[string]string{}
	superseded := map[string]bool{}
	for _, e := range events {
		if e.Kind == "Fence" {
			continue
		}
		// Status updates by the kubelet keep the fence the controller wrote;
		// only a create or a change of fence is a write by the controller.
		prev, seen := latest[e.UID]
		written := e.Type == "add" || (e.Type == "update" && seen && prev.Fence != e.Fence)
		if f := inForce(e.Shard, e.RV); written && e.Fence < f && !superseded[e.UID] {
			superseded[e.UID] = true
			r.add(SupersededWrite, "%s %s/%s written with fence %d after shard %s was raised to %d", e.Kind, e.NS, e.Name, e.Fence, e.Shard, f)
		}
		latest[e.UID] = e
		// A Service travels with its Deployment; count workloads only.
		if e.Kind == "Service" {
			continue
		}
		if live[e.Job] == nil {
			live[e.Job] = map[string]string{}
		}
		if e.Type != "delete" && !e.Finished && !e.Deleting {
			live[e.Job][e.UID] = e.Name
		} else {
			delete(live[e.Job], e.UID)
		}
		if len(live[e.Job]) > 1 && !dup[e.Job] {
			dup[e.Job] = true
			var names []string
			for _, n := range live[e.Job] {
				names = append(names, n)
			}
			sort.Strings(names)
			r.add(DuplicateLive, "job %s had %d unfinished workloads at once: %v", e.Job, len(names), names)
		}
	}
	return nil
}

func listObjects(ctx context.Context, kube kubernetes.Interface) ([]Event, error) {
	opts := metav1.ListOptions{LabelSelector: "atlas.dev/managed=true"}
	var out []Event
	keep := func(kind string, o any) {
		if e, ok := toEvent(kind, o); ok {
			out = append(out, e)
		}
	}
	pods, err := kube.CoreV1().Pods("").List(ctx, opts)
	if err != nil {
		return nil, err
	}
	for i := range pods.Items {
		keep("Pod", &pods.Items[i])
	}
	deps, err := kube.AppsV1().Deployments("").List(ctx, opts)
	if err != nil {
		return nil, err
	}
	for i := range deps.Items {
		keep("Deployment", &deps.Items[i])
	}
	svcs, err := kube.CoreV1().Services("").List(ctx, opts)
	if err != nil {
		return nil, err
	}
	for i := range svcs.Items {
		keep("Service", &svcs.Items[i])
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
