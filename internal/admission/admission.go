// Package admission decides which queued jobs start next. It is a pure
// function of a snapshot, so the same snapshot always gives the same answer,
// and a new admission leader after a failover needs no state from the old one.
//
// The policy, in order:
//
//  1. Priority classes are strict. Nothing from a lower class is admitted
//     while a higher class job that fits is waiting.
//  2. Within a class, the next job comes from the tenant with the smallest
//     weighted usage: (held jobs + held GPUs) divided by weight. Usage counts a
//     job as one unit plus its GPUs, so a tenant running only CPU inference
//     still pays for what it holds.
//  3. Within a tenant and class, jobs start in submission order. A head job
//     that does not fit its tenant's budget blocks that tenant's class rather
//     than letting smaller jobs jump it, which would starve large jobs.
//  4. When the job whose turn it is fits its tenant but not the cluster's
//     free GPUs, no further GPU job is admitted in that round, from any
//     tenant or class. Without that reservation a stream of small jobs would
//     keep a large one waiting forever. Jobs that need no GPU may still start.
package admission

import (
	"sort"
	"time"
)

type Tenant struct {
	ID            string
	Weight        int
	MaxConcurrent int
	GPUQuota      int
	HeldJobs      int
	HeldGPUs      int
}

type Candidate struct {
	ID          string
	Tenant      string
	Rank        int
	GPUs        int
	SubmittedAt time.Time
}

// Capacity is what the cluster can still take. Slots bounds the number of
// jobs Atlas runs at once overall, whatever their GPUs.
type Capacity struct {
	FreeGPUs  int
	FreeSlots int
}

type Reason string

const (
	TenantConcurrency Reason = "tenant_concurrency"
	TenantGPUQuota    Reason = "tenant_gpu_quota"
	ClusterGPUs       Reason = "cluster_gpus"
	ClusterSlots      Reason = "cluster_slots"
	// OverQuotaForever marks a job that can never run: it asks for more GPUs
	// than its tenant's whole quota. It is reported so the caller can fail it
	// instead of leaving it to block its tenant's queue.
	OverQuotaForever Reason = "exceeds_tenant_quota"
	Behind           Reason = "behind_blocked_head"
)

type Result struct {
	Admit   []string
	Blocked map[string]Reason
}

type lane struct {
	tenant *Tenant
	queue  []Candidate
}

func Plan(tenants []Tenant, cands []Candidate, c Capacity) Result {
	res := Result{Blocked: map[string]Reason{}}
	byID := map[string]*Tenant{}
	for i := range tenants {
		t := tenants[i]
		byID[t.ID] = &t
	}

	ranks := map[int]map[string]*lane{}
	for _, cand := range cands {
		t, ok := byID[cand.Tenant]
		if !ok {
			continue
		}
		if ranks[cand.Rank] == nil {
			ranks[cand.Rank] = map[string]*lane{}
		}
		l := ranks[cand.Rank][cand.Tenant]
		if l == nil {
			l = &lane{tenant: t}
			ranks[cand.Rank][cand.Tenant] = l
		}
		l.queue = append(l.queue, cand)
	}
	var order []int
	for r := range ranks {
		order = append(order, r)
	}
	sort.Ints(order)

	gpusReserved := false
	for _, r := range order {
		lanes := make([]*lane, 0, len(ranks[r]))
		for _, l := range ranks[r] {
			sort.SliceStable(l.queue, func(i, j int) bool {
				if !l.queue[i].SubmittedAt.Equal(l.queue[j].SubmittedAt) {
					return l.queue[i].SubmittedAt.Before(l.queue[j].SubmittedAt)
				}
				return l.queue[i].ID < l.queue[j].ID
			})
			lanes = append(lanes, l)
		}
		// Map order is random; sorting keeps every leader's answer identical.
		sort.Slice(lanes, func(i, j int) bool { return lanes[i].tenant.ID < lanes[j].tenant.ID })
		for {
			var best *lane
			for _, l := range lanes {
				if len(l.queue) == 0 {
					continue
				}
				if reason, stop := tenantBlocked(l.tenant, l.queue[0]); stop {
					res.block(l, reason)
					continue
				}
				if best == nil || less(l, best) {
					best = l
				}
			}
			if best == nil {
				break
			}
			head := best.queue[0]
			if c.FreeSlots <= 0 {
				for _, rest := range order {
					for _, l := range ranks[rest] {
						res.block(l, ClusterSlots)
					}
				}
				return res
			}
			// The fair share order decides who gets the next GPUs. If that is a
			// job the cluster cannot fit yet, the GPUs that free up are kept for
			// it rather than handed to whoever comes next.
			if head.GPUs > 0 && (gpusReserved || head.GPUs > c.FreeGPUs) {
				gpusReserved = true
				res.block(best, ClusterGPUs)
				continue
			}
			best.queue = best.queue[1:]
			res.Admit = append(res.Admit, head.ID)
			best.tenant.HeldJobs++
			best.tenant.HeldGPUs += head.GPUs
			c.FreeGPUs -= head.GPUs
			c.FreeSlots--
		}
	}
	return res
}

func (r Result) block(l *lane, reason Reason) {
	if len(l.queue) == 0 {
		return
	}
	r.Blocked[l.queue[0].ID] = reason
	for _, rest := range l.queue[1:] {
		r.Blocked[rest.ID] = Behind
	}
	l.queue = nil
}

func tenantBlocked(t *Tenant, head Candidate) (Reason, bool) {
	switch {
	case head.GPUs > t.GPUQuota:
		return OverQuotaForever, true
	case t.HeldJobs >= t.MaxConcurrent:
		return TenantConcurrency, true
	case t.HeldGPUs+head.GPUs > t.GPUQuota:
		return TenantGPUQuota, true
	}
	return "", false
}

// less orders lanes by weighted usage, then by the age of their head job, then
// by tenant id, so ties resolve the same way on every leader.
func less(a, b *lane) bool {
	// Compare ua/wa < ub/wb without division.
	ua := int64(a.tenant.HeldJobs+a.tenant.HeldGPUs) * int64(b.tenant.Weight)
	ub := int64(b.tenant.HeldJobs+b.tenant.HeldGPUs) * int64(a.tenant.Weight)
	if ua != ub {
		return ua < ub
	}
	ha, hb := a.queue[0], b.queue[0]
	if !ha.SubmittedAt.Equal(hb.SubmittedAt) {
		return ha.SubmittedAt.Before(hb.SubmittedAt)
	}
	return a.tenant.ID < b.tenant.ID
}
