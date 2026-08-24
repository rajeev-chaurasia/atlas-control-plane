//go:build !fault_crash && !fault_slow && !fault_errors && !fault_unready && !fault_pause

// Package fault lets the release qualification build deliberately broken
// controller images. Each fault exists only in a binary built with its build
// tag; this file is what every normal build gets, and it does nothing.
package fault

import "context"

const Name = ""

// Start runs alongside the controller. A crash fault exits the process here.
func Start(context.Context) {}

// BeforeWrite runs before each reconciler write and may delay or fail it.
func BeforeWrite(context.Context) error { return nil }

// Ready reports whether the process should claim to be ready.
func Ready() bool { return true }

// AfterClaim runs between recording an object claim in Postgres and writing
// the object to Kubernetes, the window a stale controller can exploit.
func AfterClaim(context.Context) {}

// WriteContext is the context Kubernetes writes run under.
func WriteContext(ctx context.Context) context.Context { return ctx }

// Frozen reports whether the process is meant to be frozen right now, so that
// lease renewal stops along with everything else, as it would in a real pause.
func Frozen() bool { return false }
