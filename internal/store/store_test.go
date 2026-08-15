package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/fencemode"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lease"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lifecycle"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/spec"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/testdb"
)

func setup(t *testing.T) (*store.Store, context.Context) {
	t.Helper()
	s := &store.Store{Pool: testdb.Open(t, "store")}
	ctx := context.Background()
	if err := s.UpsertTenant(ctx, store.Tenant{ID: "t1", Namespace: "tenant-t1", Weight: 1, MaxConcurrent: 4, GPUQuota: 4, MaxQueued: 3, TokenSHA256: "h1"}); err != nil {
		t.Fatal(err)
	}
	return s, ctx
}

func job(key string) spec.Spec {
	sp := spec.Spec{Kind: spec.Training, Name: "mnist", IdempotencyKey: key, GPUs: 1, Image: "img:1"}
	sp.Normalize()
	return sp
}

func TestSubmitIsIdempotentAndRejectsReuse(t *testing.T) {
	s, ctx := setup(t)
	a, created, err := s.Submit(ctx, "t1", job("k1"))
	if err != nil || !created {
		t.Fatalf("first: %v %v", created, err)
	}
	b, created, err := s.Submit(ctx, "t1", job("k1"))
	if err != nil || created || b.ID != a.ID {
		t.Fatalf("repeat: %v %v %s vs %s", created, err, b.ID, a.ID)
	}
	other := job("k1")
	other.GPUs = 2
	if _, _, err := s.Submit(ctx, "t1", other); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("reuse with a different spec: %v", err)
	}
	if a.Shard != spec.ShardOf("t1") || a.State != lifecycle.Queued || a.Attempt != 1 {
		t.Fatalf("recorded job: %+v", a)
	}
}

func TestSubmitStopsAtTheQueueBound(t *testing.T) {
	s, ctx := setup(t)
	for _, k := range []string{"a", "b", "c"} {
		if _, _, err := s.Submit(ctx, "t1", job(k)); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := s.Submit(ctx, "t1", job("d")); !errors.Is(err, store.ErrQueueFull) {
		t.Fatalf("fourth into a queue of three: %v", err)
	}
	// A repeat of an accepted job is still answered when the queue is full.
	if _, created, err := s.Submit(ctx, "t1", job("a")); err != nil || created {
		t.Fatalf("repeat into a full queue: %v %v", created, err)
	}
}

func TestMovesNeedTheCurrentFence(t *testing.T) {
	s, ctx := setup(t)
	j, _, _ := s.Submit(ctx, "t1", job("k"))
	old, _, _ := lease.Acquire(ctx, s.Pool, "admission", "a", 30*time.Millisecond)
	time.Sleep(60 * time.Millisecond)
	cur, _, _ := lease.Acquire(ctx, s.Pool, "admission", "b", time.Minute)

	m := store.Move{JobID: j.ID, From: lifecycle.Queued, Attempt: 1, Event: lifecycle.Admit}
	stale := store.Authority{Lease: "admission", Fence: old.Fence, Holder: "a"}
	_, err := s.Apply(ctx, lifecycle.DefaultPolicy, stale, m, j.MaxAttempts)
	if !fencemode.Enforced {
		// The negative control's build: the stale holder must get through,
		// or that run would not be testing an unfenced system at all.
		if err != nil {
			t.Fatalf("the nofence build still refused a stale fence: %v", err)
		}
		return
	}
	if !errors.Is(err, store.ErrStale) {
		t.Fatalf("stale fence moved the job: %v", err)
	}
	now := store.Authority{Lease: "admission", Fence: cur.Fence, Holder: "b"}
	if _, err := s.Apply(ctx, lifecycle.DefaultPolicy, now, m, j.MaxAttempts); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply(ctx, lifecycle.DefaultPolicy, now, m, j.MaxAttempts); !errors.Is(err, store.ErrStale) {
		t.Fatalf("the same move applied twice: %v", err)
	}
	got, _ := s.Job(ctx, j.ID)
	if got.State != lifecycle.Admitted || got.AdmitFence == nil || *got.AdmitFence != cur.Fence {
		t.Fatalf("after admit: %+v", got)
	}
}

func TestAPIMayOnlyCancel(t *testing.T) {
	s, ctx := setup(t)
	j, _, _ := s.Submit(ctx, "t1", job("k"))
	m := store.Move{JobID: j.ID, From: lifecycle.Queued, Attempt: 1, Event: lifecycle.Admit}
	if _, err := s.Apply(ctx, lifecycle.DefaultPolicy, store.APIAuthority, m, 3); err == nil {
		t.Fatal("the api admitted a job")
	}
	m.Event = lifecycle.Cancel
	if _, err := s.Apply(ctx, lifecycle.DefaultPolicy, store.APIAuthority, m, 3); err != nil {
		t.Fatal(err)
	}
}

func TestRetryClearsTheAttemptAndRecordsTheLedger(t *testing.T) {
	s, ctx := setup(t)
	j, _, _ := s.Submit(ctx, "t1", job("k"))
	adm, _, _ := lease.Acquire(ctx, s.Pool, "admission", "a", time.Minute)
	sh, _, _ := lease.Acquire(ctx, s.Pool, "shard-x", "a", time.Minute)
	admA := store.Authority{Lease: "admission", Fence: adm.Fence, Holder: "a"}
	shA := store.Authority{Lease: "shard-x", Fence: sh.Fence, Holder: "a"}

	steps := []struct {
		a  store.Authority
		m  store.Move
		to lifecycle.State
	}{
		{admA, store.Move{JobID: j.ID, From: lifecycle.Queued, Attempt: 1, Event: lifecycle.Admit}, lifecycle.Admitted},
		{shA, store.Move{JobID: j.ID, From: lifecycle.Admitted, Attempt: 1, Event: lifecycle.Start}, lifecycle.Running},
		{shA, store.Move{JobID: j.ID, From: lifecycle.Running, Attempt: 1, Event: lifecycle.AttemptFailed, Reason: "node lost"}, lifecycle.Queued},
	}
	for i, st := range steps {
		if i == 1 {
			if err := s.ClaimObject(ctx, shA, j.ID, 1, "mnist-x-a1"); err != nil {
				t.Fatal(err)
			}
		}
		d, err := s.Apply(ctx, lifecycle.DefaultPolicy, st.a, st.m, j.MaxAttempts)
		if err != nil || d.To != st.to {
			t.Fatalf("step %d: %v %v", i, d.To, err)
		}
	}
	got, _ := s.Job(ctx, j.ID)
	if got.Attempt != 2 || got.ObjectName != nil || got.AdmitFence != nil || !got.NotBefore.After(got.SubmittedAt) {
		t.Fatalf("after retry: %+v", got)
	}
	var n int
	s.Pool.QueryRow(ctx, `SELECT count(*) FROM transitions WHERE spec_id = $1`, j.ID).Scan(&n)
	if n != 3 {
		t.Fatalf("%d ledger rows", n)
	}
	// The superseded attempt can no longer claim an object.
	if err := s.ClaimObject(ctx, shA, j.ID, 1, "mnist-x-a1"); !errors.Is(err, store.ErrStale) {
		t.Fatalf("old attempt claimed: %v", err)
	}
}
