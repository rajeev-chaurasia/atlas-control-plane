//go:build fault_crash

package fault

import (
	"context"
	"os"
	"time"
)

const Name = "crash"

// Start exits after a short while, so the pod crash-loops after having
// looked healthy for long enough to pass its first readiness checks.
func Start(ctx context.Context) {
	go func() {
		select {
		case <-ctx.Done():
		case <-time.After(45 * time.Second):
			os.Exit(3)
		}
	}()
}

func BeforeWrite(context.Context) error { return nil }
func Ready() bool                       { return true }

func AfterClaim(context.Context) {}

func WriteContext(ctx context.Context) context.Context { return ctx }

// Frozen is false: this fault does not freeze the process.
func Frozen() bool { return false }
