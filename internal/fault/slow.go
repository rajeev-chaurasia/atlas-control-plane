//go:build fault_slow

package fault

import (
	"context"
	"time"
)

const Name = "slow"

func Start(context.Context) {}

// BeforeWrite adds latency to every write: the release works, but slower
// than the stable one, which only an SLO comparison can catch.
func BeforeWrite(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(600 * time.Millisecond):
		return nil
	}
}

func Ready() bool { return true }

func AfterClaim(context.Context) {}

func WriteContext(ctx context.Context) context.Context { return ctx }

// Frozen is false: this fault does not freeze the process.
func Frozen() bool { return false }
