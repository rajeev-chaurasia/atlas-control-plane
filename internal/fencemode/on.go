//go:build !nofence

// Package fencemode says whether fences are enforced. Only the negative
// control's image is built with the nofence tag, which turns off every fence
// check at once: in Postgres, in the reconciler, and in the admission
// policies, which that run also leaves uninstalled.
package fencemode

const Enforced = true
