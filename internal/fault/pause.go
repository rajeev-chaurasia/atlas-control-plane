//go:build fault_pause

package fault

import (
	"context"
	"math/rand/v2"
	"sync/atomic"
	"time"
)

const Name = "pause"

func Start(context.Context) {}

func BeforeWrite(context.Context) error { return nil }

func Ready() bool { return true }

// AfterClaim occasionally freezes for longer than the lease TTL, as a long
// garbage collection pause, a CPU throttled container or a stalled node
// would, after the controller has decided to write and before it writes.
// Lease renewal stops for the same time through Frozen: a pause that only
// held this goroutine would leave the lease renewing behind it, and the
// controller would never become the stale holder this fault exists to make.
//
// At most one pause starts per process every two minutes. Each pause costs
// the process every shard it holds, and the takeover's adoptions are claims
// too, so a per-claim chance alone would set off pause after pause.
func AfterClaim(context.Context) {
	now := time.Now().UnixNano()
	last := lastFreeze.Load()
	if rand.IntN(25) == 0 && now-last > int64(2*time.Minute) && lastFreeze.CompareAndSwap(last, now) {
		Freeze(25 * time.Second)
	}
}

var lastFreeze atomic.Int64

// Freeze stops lease renewal for d and sleeps through it.
func Freeze(d time.Duration) {
	until := time.Now().Add(d).UnixNano()
	for {
		cur := frozenUntil.Load()
		if cur >= until || frozenUntil.CompareAndSwap(cur, until) {
			break
		}
	}
	time.Sleep(time.Until(time.Unix(0, until)))
}

var frozenUntil atomic.Int64

func Frozen() bool { return time.Now().UnixNano() < frozenUntil.Load() }

// WriteContext detaches the write from the lease's cancellation. A frozen
// process does not run its own deadline timer either, so on waking it
// writes before it notices anything; this is what makes the fence, rather
// than the controller's own caution, the thing being tested.
func WriteContext(ctx context.Context) context.Context { return context.WithoutCancel(ctx) }
