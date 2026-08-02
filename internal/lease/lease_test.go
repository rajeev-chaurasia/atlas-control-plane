package lease

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/testdb"
)

func TestFenceIncreasesAcrossGrants(t *testing.T) {
	pool := testdb.Open(t, "lease")
	ctx := context.Background()

	a, ok, err := Acquire(ctx, pool, "shard-0", "a", time.Minute)
	if err != nil || !ok {
		t.Fatalf("first acquire: %v %v", ok, err)
	}
	if _, ok, _ := Acquire(ctx, pool, "shard-0", "b", time.Minute); ok {
		t.Fatal("acquired a held lease")
	}
	if _, ok, _ := Acquire(ctx, pool, "shard-0", "a", time.Minute); ok {
		t.Fatal("the holder was granted its own lease again")
	}
	if ok, _ := Release(ctx, pool, a); !ok {
		t.Fatal("holder could not release")
	}
	b, ok, _ := Acquire(ctx, pool, "shard-0", "b", time.Minute)
	if !ok || b.Fence != a.Fence+1 {
		t.Fatalf("fence %d after %d", b.Fence, a.Fence)
	}
}

func TestExpiredLeaseIsTakenAndOldFenceIsPowerless(t *testing.T) {
	pool := testdb.Open(t, "lease")
	ctx := context.Background()

	old, _, _ := Acquire(ctx, pool, "admission", "a", 50*time.Millisecond)
	time.Sleep(120 * time.Millisecond)
	cur, ok, _ := Acquire(ctx, pool, "admission", "b", time.Minute)
	if !ok {
		t.Fatal("expired lease was not taken over")
	}
	if _, ok, _ := Renew(ctx, pool, old, time.Minute); ok {
		t.Error("stale holder renewed")
	}
	if ok, _ := Release(ctx, pool, old); ok {
		t.Error("stale holder released the new holder's lease")
	}
	if _, ok, _ := Renew(ctx, pool, cur, time.Minute); !ok {
		t.Error("current holder could not renew")
	}
}

func TestLapsedButUntakenLeaseStillRenews(t *testing.T) {
	pool := testdb.Open(t, "lease")
	ctx := context.Background()
	g, _, _ := Acquire(ctx, pool, "shard-1", "a", 30*time.Millisecond)
	time.Sleep(60 * time.Millisecond)
	if _, ok, _ := Renew(ctx, pool, g, time.Minute); !ok {
		t.Fatal("a lapsed lease nobody took could not be renewed by its holder")
	}
}

func TestConcurrentAcquireHasOneWinner(t *testing.T) {
	pool := testdb.Open(t, "lease")
	ctx := context.Background()
	var wg sync.WaitGroup
	wins := make(chan Grant, 32)
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if g, ok, err := Acquire(ctx, pool, "shard-2", string(rune('a'+i%26)), time.Minute); err == nil && ok {
				wins <- g
			}
		}(i)
	}
	wg.Wait()
	close(wins)
	if n := len(wins); n != 1 {
		t.Fatalf("%d winners", n)
	}
}

// A takeover must wait for a write that is already checking the old fence,
// otherwise that write could commit after the new holder started and the two
// would interleave. The check reads the lease row FOR SHARE for exactly this.
func TestTakeoverWaitsForAWriteUnderTheOldFence(t *testing.T) {
	pool := testdb.Open(t, "lease")
	ctx := context.Background()
	old, _, _ := Acquire(ctx, pool, "shard-3", "a", 50*time.Millisecond)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var held bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM leases WHERE name = $1 AND fence = $2 FOR SHARE)`,
		old.Name, old.Fence).Scan(&held); err != nil || !held {
		t.Fatalf("fence check: %v %v", held, err)
	}
	time.Sleep(80 * time.Millisecond)

	acquired := make(chan time.Time, 1)
	go func() {
		if _, ok, err := Acquire(ctx, pool, "shard-3", "b", time.Minute); err == nil && ok {
			acquired <- time.Now()
		}
		close(acquired)
	}()
	select {
	case <-acquired:
		t.Fatal("takeover went through while a write under the old fence was open")
	case <-time.After(300 * time.Millisecond):
	}
	committed := time.Now()
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	at, ok := <-acquired
	if !ok || at.Before(committed) {
		t.Fatalf("takeover %v before commit %v (ok=%v)", at, committed, ok)
	}
}
