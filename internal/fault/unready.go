//go:build fault_unready

package fault

import "context"

const Name = "unready"

func Start(context.Context) {}

func BeforeWrite(context.Context) error { return nil }

// Ready is false: the rollout never becomes available, so the gate must
// decide from the absence of a healthy canary rather than from its metrics.
func Ready() bool { return false }

func AfterClaim(context.Context) {}

func WriteContext(ctx context.Context) context.Context { return ctx }

// Frozen is false: this fault does not freeze the process.
func Frozen() bool { return false }
