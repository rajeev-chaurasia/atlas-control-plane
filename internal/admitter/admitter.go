// Package admitter runs admission rounds while holding the admission lease:
// read a snapshot, plan with the pure admission policy, and apply each
// decision under the lease's fence.
package admitter

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/admission"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lease"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lifecycle"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
)

// CapacityFunc reports the GPUs the cluster has in total. Free capacity is
// that minus what admitted and running jobs already hold, so a job admitted
// but not yet scheduled still counts against it.
type CapacityFunc func(ctx context.Context) (gpus int, err error)

type Observer interface {
	Round(d time.Duration, admitted, blocked int)
	Admitted(tenant string, wait time.Duration)
}

type nopObserver struct{}

func (nopObserver) Round(time.Duration, int, int)  {}
func (nopObserver) Admitted(string, time.Duration) {}

type Admitter struct {
	Store     *store.Store
	Holder    string
	Policy    lifecycle.Policy
	Capacity  CapacityFunc
	MaxSlots  int
	PerTenant int
	Interval  time.Duration
	Parallel  int
	Observer  Observer
}

// Work is the function leader.Run calls while the admission lease is held.
func (a *Admitter) Work(ctx context.Context, g lease.Grant) {
	auth := store.Authority{Lease: g.Name, Fence: g.Fence, Holder: a.Holder}
	t := time.NewTicker(a.Interval)
	defer t.Stop()
	for ctx.Err() == nil {
		if _, err := a.Round(ctx, auth); err != nil && ctx.Err() == nil {
			if errors.Is(err, errFenced) {
				slog.Warn("admission round rejected by fence; stopping", "fence", g.Fence)
				return
			}
			slog.Warn("admission round failed", "err", err)
		}
		select {
		case <-ctx.Done():
		case <-t.C:
		}
	}
}

var errFenced = errors.New("fenced out")

// Round runs one admission pass and returns how many jobs it admitted.
func (a *Admitter) Round(ctx context.Context, auth store.Authority) (int, error) {
	if a.Observer == nil {
		a.Observer = nopObserver{}
	}
	start := time.Now()
	snap, err := a.Store.Snapshot(ctx, a.PerTenant)
	if err != nil {
		return 0, err
	}
	if len(snap.Queued) == 0 {
		return 0, nil
	}
	total, err := a.Capacity(ctx)
	if err != nil {
		return 0, err
	}
	cands := make([]admission.Candidate, 0, len(snap.Queued))
	for _, q := range snap.Queued {
		cands = append(cands, q.Candidate)
	}
	plan := admission.Plan(snap.Tenants, cands, admission.Capacity{
		FreeGPUs:  total - snap.HeldGPUs,
		FreeSlots: a.MaxSlots - snap.HeldJobs,
	})

	type op struct {
		q  store.QueuedJob
		ev lifecycle.Event
	}
	var ops []op
	for _, id := range plan.Admit {
		ops = append(ops, op{snap.Queued[id], lifecycle.Admit})
	}
	for id, why := range plan.Blocked {
		if why == admission.OverQuotaForever {
			ops = append(ops, op{snap.Queued[id], lifecycle.Reject})
		}
	}

	var mu sync.Mutex
	var admitted, stale int
	sem := make(chan struct{}, max(a.Parallel, 1))
	var wg sync.WaitGroup
	for _, o := range ops {
		sem <- struct{}{}
		wg.Add(1)
		go func(o op) {
			defer wg.Done()
			defer func() { <-sem }()
			reason := ""
			if o.ev == lifecycle.Reject {
				reason = string(admission.OverQuotaForever)
			}
			_, err := a.Store.Apply(ctx, a.Policy, auth, store.Move{
				JobID: o.q.ID, From: lifecycle.Queued, Attempt: o.q.Attempt, Event: o.ev,
				Reason: reason, Jitter: rand.Float64(),
			}, o.q.MaxAttempts)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil && o.ev == lifecycle.Admit:
				admitted++
				a.Observer.Admitted(o.q.Tenant, time.Since(o.q.SubmittedAt))
			case errors.Is(err, store.ErrStale):
				stale++
			case err != nil && ctx.Err() == nil:
				slog.Warn("admission move failed", "job", o.q.ID, "err", err)
			}
		}(o)
	}
	wg.Wait()
	a.Observer.Round(time.Since(start), admitted, len(plan.Blocked))
	// Every move refused at once means the fence moved, not that every job
	// was cancelled in the same instant.
	if stale > 0 && stale == len(ops) {
		return admitted, errFenced
	}
	return admitted, nil
}
