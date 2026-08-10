//go:build !fault_crash && !fault_slow && !fault_errors && !fault_unready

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
