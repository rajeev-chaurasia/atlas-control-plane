package admitter

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lease"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lifecycle"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/spec"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/testdb"
)

func setup(t *testing.T) (*store.Store, context.Context) {
	s := &store.Store{Pool: testdb.Open(t, "admitter")}
	ctx := context.Background()
	for i, w := range []int{1, 3} {
		id := fmt.Sprintf("t%d", i)
		if err := s.UpsertTenant(ctx, store.Tenant{ID: id, Namespace: "tenant-" + id, Weight: w, MaxConcurrent: 50, GPUQuota: 50, MaxQueued: 100, TokenSHA256: id}); err != nil {
			t.Fatal(err)
		}
		for j := 0; j < 40; j++ {
			sp := spec.Spec{Kind: spec.Training, Name: "j", IdempotencyKey: fmt.Sprint(j), GPUs: 1, Image: "i"}
			sp.Normalize()
			if _, _, err := s.Submit(ctx, id, sp); err != nil {
				t.Fatal(err)
			}
		}
	}
	return s, ctx
}

func TestRoundAdmitsByWeightWithinCapacity(t *testing.T) {
	s, ctx := setup(t)
	g, _, _ := lease.Acquire(ctx, s.Pool, "admission", "a", time.Minute)
	a := &Admitter{Store: s, Holder: "a", Policy: lifecycle.DefaultPolicy, MaxSlots: 1000, PerTenant: 64, Parallel: 8,
		Capacity: func(context.Context) (int, error) { return 16, nil }}
	n, err := a.Round(ctx, store.Authority{Lease: "admission", Fence: g.Fence, Holder: "a"})
	if err != nil || n != 16 {
		t.Fatalf("admitted %d: %v", n, err)
	}
	var w1, w3 int
	s.Pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE tenant_id = 't0'), count(*) FILTER (WHERE tenant_id = 't1') FROM specs WHERE state = 'ADMITTED'`).Scan(&w1, &w3)
	if w1 != 4 || w3 != 12 {
		t.Fatalf("weights 1:3 admitted %d:%d", w1, w3)
	}
	// Capacity is held by what was admitted, so a second round admits nothing.
	if n, _ := a.Round(ctx, store.Authority{Lease: "admission", Fence: g.Fence, Holder: "a"}); n != 0 {
		t.Fatalf("second round admitted %d into a full cluster", n)
	}
}

func TestStaleFenceAdmitsNothing(t *testing.T) {
	s, ctx := setup(t)
	old, _, _ := lease.Acquire(ctx, s.Pool, "admission", "a", 20*time.Millisecond)
	time.Sleep(40 * time.Millisecond)
	lease.Acquire(ctx, s.Pool, "admission", "b", time.Minute)
	a := &Admitter{Store: s, Holder: "a", Policy: lifecycle.DefaultPolicy, MaxSlots: 1000, PerTenant: 64, Parallel: 8,
		Capacity: func(context.Context) (int, error) { return 16, nil }}
	n, err := a.Round(ctx, store.Authority{Lease: "admission", Fence: old.Fence, Holder: "a"})
	if n != 0 || !errors.Is(err, errFenced) {
		t.Fatalf("stale holder admitted %d: %v", n, err)
	}
}
