package admission

import (
	"fmt"
	"math/rand"
	"testing"
	"time"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func cand(id, tenant string, rank, gpus, at int) Candidate {
	return Candidate{ID: id, Tenant: tenant, Rank: rank, GPUs: gpus, SubmittedAt: t0.Add(time.Duration(at) * time.Second)}
}

func randomSnapshot(r *rand.Rand) ([]Tenant, []Candidate, Capacity) {
	var ts []Tenant
	var cs []Candidate
	n := 1 + r.Intn(12)
	for i := 0; i < n; i++ {
		t := Tenant{ID: fmt.Sprintf("t%02d", i), Weight: 1 + r.Intn(4), MaxConcurrent: r.Intn(6), GPUQuota: r.Intn(10)}
		t.HeldJobs = r.Intn(t.MaxConcurrent + 1)
		t.HeldGPUs = r.Intn(t.GPUQuota + 1)
		ts = append(ts, t)
		for j := 0; j < r.Intn(8); j++ {
			cs = append(cs, cand(fmt.Sprintf("%s-%d", t.ID, j), t.ID, r.Intn(3), r.Intn(4), r.Intn(50)))
		}
	}
	return ts, cs, Capacity{FreeGPUs: r.Intn(16), FreeSlots: r.Intn(20)}
}

// Every admitted set must fit every budget it touches, whatever the snapshot.
func TestNeverExceedsABudget(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for round := 0; round < 20000; round++ {
		ts, cs, c := randomSnapshot(r)
		res := Plan(ts, cs, c)
		byID := map[string]Candidate{}
		for _, x := range cs {
			byID[x.ID] = x
		}
		held := map[string][2]int{}
		for _, tn := range ts {
			held[tn.ID] = [2]int{tn.HeldJobs, tn.HeldGPUs}
		}
		gpus, slots := 0, 0
		for _, id := range res.Admit {
			x := byID[id]
			h := held[x.Tenant]
			h[0]++
			h[1] += x.GPUs
			held[x.Tenant] = h
			gpus += x.GPUs
			slots++
		}
		if gpus > c.FreeGPUs || slots > c.FreeSlots {
			t.Fatalf("round %d: cluster overcommitted: %d gpus of %d, %d slots of %d", round, gpus, c.FreeGPUs, slots, c.FreeSlots)
		}
		for _, tn := range ts {
			h := held[tn.ID]
			grew := h[0] > tn.HeldJobs
			if grew && (h[0] > tn.MaxConcurrent || h[1] > tn.GPUQuota) {
				t.Fatalf("round %d: tenant %s over budget: %v against %+v", round, tn.ID, h, tn)
			}
		}
	}
}

// Within one tenant and class, admission follows submission order.
func TestTenantOrderIsFIFOWithinAClass(t *testing.T) {
	r := rand.New(rand.NewSource(2))
	for round := 0; round < 5000; round++ {
		ts, cs, c := randomSnapshot(r)
		res := Plan(ts, cs, c)
		admitted := map[string]bool{}
		for _, id := range res.Admit {
			admitted[id] = true
		}
		for _, a := range cs {
			for _, b := range cs {
				if a.Tenant == b.Tenant && a.Rank == b.Rank && a.SubmittedAt.Before(b.SubmittedAt) && admitted[b.ID] && !admitted[a.ID] {
					t.Fatalf("round %d: %s admitted ahead of older %s", round, b.ID, a.ID)
				}
			}
		}
	}
}

// A lower class job is admitted only when no higher class job was left
// waiting for a reason that the lower job would not also hit.
func TestPriorityIsStrict(t *testing.T) {
	ts := []Tenant{{ID: "a", Weight: 1, MaxConcurrent: 10, GPUQuota: 10}, {ID: "b", Weight: 1, MaxConcurrent: 10, GPUQuota: 10}}
	cs := []Candidate{cand("low", "a", 2, 1, 0), cand("high", "b", 0, 1, 5)}
	res := Plan(ts, cs, Capacity{FreeGPUs: 1, FreeSlots: 5})
	if len(res.Admit) != 1 || res.Admit[0] != "high" {
		t.Fatalf("admitted %v", res.Admit)
	}
}

// With every tenant backlogged, admissions follow the weights.
func TestWeightsDivideContendedCapacity(t *testing.T) {
	ts := []Tenant{
		{ID: "w1", Weight: 1, MaxConcurrent: 1000, GPUQuota: 1000},
		{ID: "w2", Weight: 2, MaxConcurrent: 1000, GPUQuota: 1000},
		{ID: "w4", Weight: 4, MaxConcurrent: 1000, GPUQuota: 1000},
	}
	var cs []Candidate
	for i := 0; i < 400; i++ {
		for _, tn := range ts {
			cs = append(cs, cand(fmt.Sprintf("%s-%d", tn.ID, i), tn.ID, 1, 1, i))
		}
	}
	res := Plan(ts, cs, Capacity{FreeGPUs: 700, FreeSlots: 1000})
	got := map[byte]int{}
	for _, id := range res.Admit {
		got[id[1]]++
	}
	// 700 GPUs, each job costs 2 usage units: shares 1:2:4 give 100, 200, 400.
	for w, want := range map[byte]int{'1': 100, '2': 200, '4': 400} {
		if d := got[w] - want; d < -1 || d > 1 {
			t.Errorf("weight %c admitted %d, want %d", w, got[w], want)
		}
	}
}

// A large job must not be starved by a stream of small ones: once it fits its
// tenant but not the cluster, small GPU jobs stop being admitted until it runs.
func TestLargeJobIsNotStarved(t *testing.T) {
	ts := []Tenant{{ID: "big", Weight: 1, MaxConcurrent: 10, GPUQuota: 8}, {ID: "small", Weight: 1, MaxConcurrent: 100, GPUQuota: 100}}
	// Eight GPUs in all: four free, four held by small jobs already running.
	free := 4
	smallRunning := []int{0, 0, 0, 0}
	admittedBig := false
	for tick := 0; tick < 50 && !admittedBig; tick++ {
		cs := []Candidate{cand("bigjob", "big", 1, 8, 0)}
		for i := 0; i < 5; i++ {
			cs = append(cs, cand(fmt.Sprintf("s%d-%d", tick, i), "small", 1, 1, tick+1))
		}
		ts[1].HeldJobs, ts[1].HeldGPUs = len(smallRunning), len(smallRunning)
		res := Plan(ts, cs, Capacity{FreeGPUs: free, FreeSlots: 100})
		for _, id := range res.Admit {
			if id == "bigjob" {
				admittedBig = true
				continue
			}
			free--
			smallRunning = append(smallRunning, tick)
		}
		// One small job finishes each tick.
		if len(smallRunning) > 0 {
			smallRunning = smallRunning[1:]
			free++
		}
	}
	if !admittedBig {
		t.Fatal("the 8 GPU job never started")
	}
}

func TestJobLargerThanItsQuotaIsReportedNotSilentlyQueued(t *testing.T) {
	ts := []Tenant{{ID: "a", Weight: 1, MaxConcurrent: 4, GPUQuota: 2}}
	res := Plan(ts, []Candidate{cand("huge", "a", 1, 4, 0), cand("next", "a", 1, 1, 1)}, Capacity{FreeGPUs: 8, FreeSlots: 8})
	if res.Blocked["huge"] != OverQuotaForever || res.Blocked["next"] != Behind {
		t.Fatalf("%+v", res)
	}
}

func TestSameSnapshotSameAnswer(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	for round := 0; round < 2000; round++ {
		ts, cs, c := randomSnapshot(r)
		a := Plan(append([]Tenant(nil), ts...), append([]Candidate(nil), cs...), c)
		r2 := rand.New(rand.NewSource(int64(round)))
		r2.Shuffle(len(cs), func(i, j int) { cs[i], cs[j] = cs[j], cs[i] })
		r2.Shuffle(len(ts), func(i, j int) { ts[i], ts[j] = ts[j], ts[i] })
		b := Plan(ts, cs, c)
		if fmt.Sprint(a.Admit) != fmt.Sprint(b.Admit) {
			t.Fatalf("round %d: input order changed the answer\n%v\n%v", round, a.Admit, b.Admit)
		}
	}
}
