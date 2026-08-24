//go:build fault_pause

package leader

import (
	"context"
	"testing"
	"time"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/fault"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lease"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/testdb"
)

// The pause fault must make a real stale holder: while one goroutine is
// frozen past the TTL, renewal stops too, so another replica wins the lease
// and the frozen one wakes up holding a fence that is no longer current.
func TestPauseLosesTheLease(t *testing.T) {
	pool := testdb.Open(t, "leader")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cfg := Config{Name: "shard-0", TTL: 200 * time.Millisecond, Retry: 20 * time.Millisecond}
	first := make(chan int64, 1)
	woke := make(chan struct{})
	go Run(ctx, pool, Config{Name: cfg.Name, Holder: "a", TTL: cfg.TTL, Retry: cfg.Retry}, func(wctx context.Context, g lease.Grant) {
		select {
		case first <- g.Fence:
		default:
			return
		}
		fault.Freeze(time.Second)
		close(woke)
	})
	stale := <-first
	// The freeze is process wide, so the other replica takes the lease
	// through the lease package rather than through Run in this process.
	b := make(chan int64, 1)
	go func() {
		for ctx.Err() == nil {
			if g, ok, err := lease.Acquire(ctx, pool, cfg.Name, "b", cfg.TTL); err == nil && ok {
				b <- g.Fence
				return
			}
			time.Sleep(cfg.Retry)
		}
	}()
	select {
	case f := <-b:
		if f <= stale {
			t.Fatalf("new holder's fence %d is not above the frozen holder's %d", f, stale)
		}
	case <-woke:
		t.Fatal("the frozen holder woke before anyone else could take its lease")
	case <-ctx.Done():
		t.Fatal("nobody took the lease while its holder was frozen")
	}
}
