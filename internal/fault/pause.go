//go:build fault_pause

package fault

import (
	"context"
	"math/rand/v2"
	"time"
)

const Name = "pause"

func Start(context.Context) {}

func BeforeWrite(context.Context) error { return nil }

func Ready() bool { return true }

// AfterClaim occasionally freezes for longer than the lease TTL, as a long
// garbage collection pause, a CPU throttled container or a stalled node
// would, after the controller has decided to write and before it writes.
func AfterClaim(context.Context) {
	if rand.IntN(25) == 0 {
		time.Sleep(25 * time.Second)
	}
}

// WriteContext detaches the write from the lease's cancellation. A frozen
// process does not run its own deadline timer either, so on waking it
// writes before it notices anything; this is what makes the fence, rather
// than the controller's own caution, the thing being tested.
func WriteContext(ctx context.Context) context.Context { return context.WithoutCancel(ctx) }
