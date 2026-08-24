//go:build fault_errors

package fault

import (
	"context"
	"errors"
	"math/rand/v2"
)

const Name = "errors"

func Start(context.Context) {}

// BeforeWrite fails a third of writes, as a release with a bad client
// setting or a broken retry path would.
func BeforeWrite(context.Context) error {
	if rand.IntN(3) == 0 {
		return errors.New("injected write failure")
	}
	return nil
}

func Ready() bool { return true }

func AfterClaim(context.Context) {}

func WriteContext(ctx context.Context) context.Context { return ctx }

// Frozen is false: this fault does not freeze the process.
func Frozen() bool { return false }
