package leader

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lease"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/testdb"
)

// Two replicas compete for one lease for a while. At no instant may both be
// running their work, measured on the local clock, which is stricter than
// the database guarantee because each replica stops at its own deadline.
func TestNeverTwoHoldersAtOnce(t *testing.T) {
	pool := testdb.Open(t, "leader")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	var running, maxRunning, wins atomic.Int32
	var wg sync.WaitGroup
	for _, name := range []string{"a", "b", "c"} {
		wg.Add(1)
		go func(holder string) {
			defer wg.Done()
			Run(ctx, pool, Config{Name: "admission", Holder: holder, TTL: 150 * time.Millisecond, Retry: 20 * time.Millisecond},
				func(ctx context.Context, g lease.Grant) {
					n := running.Add(1)
					wins.Add(1)
					for {
						if m := maxRunning.Load(); n > m && maxRunning.CompareAndSwap(m, n) {
							break
						} else if n <= m {
							break
						}
					}
					// Hold for a while, then step down so the others get turns.
					select {
					case <-ctx.Done():
					case <-time.After(100 * time.Millisecond):
					}
					running.Add(-1)
				})
		}(name)
	}
	wg.Wait()
	if maxRunning.Load() != 1 {
		t.Fatalf("%d holders ran at once", maxRunning.Load())
	}
	if wins.Load() < 3 {
		t.Fatalf("only %d grants in three seconds", wins.Load())
	}
}

// A holder that cannot renew stops its work by its own deadline, without
// waiting to be told by the database.
func TestWorkStopsWhenRenewalsStop(t *testing.T) {
	pool := testdb.Open(t, "leader")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stopped := make(chan time.Duration, 1)
	go Run(ctx, pool, Config{Name: "shard-0", Holder: "a", TTL: 200 * time.Millisecond}, func(wctx context.Context, g lease.Grant) {
		start := time.Now()
		// Steal the lease out from under the holder, as a takeover after a
		// long pause would.
		pool.Exec(context.Background(), `UPDATE leases SET fence = fence + 1, holder = 'b' WHERE name = 'shard-0'`)
		<-wctx.Done()
		stopped <- time.Since(start)
	})
	select {
	case d := <-stopped:
		if d > 200*time.Millisecond {
			t.Fatalf("stopped after %v, beyond the ttl", d)
		}
	case <-ctx.Done():
		t.Fatal("work never stopped")
	}
}
