// Package leader runs a piece of work only while holding its lease, and stops
// it before the lease could have been granted to anyone else.
//
// The fence already makes a stale holder's writes harmless. Stopping early on
// top of that keeps a stale holder from doing the work that precedes a write,
// such as reading a snapshot and building a plan, and from filling logs and
// metrics with rejected writes.
package leader

import (
	"context"
	"log/slog"
	"time"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/fault"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lease"
)

type Config struct {
	Name   string
	Holder string
	TTL    time.Duration
	// Retry is how often a replica that does not hold the lease tries again.
	Retry time.Duration
	// OnChange, if set, is told every time this replica gains or loses the
	// lease, for metrics.
	OnChange func(name string, held bool, fence int64)
}

// Run blocks until ctx ends. Each time the lease is won, work runs with a
// context that is cancelled as soon as the lease can no longer be proven:
// a renewal is refused, or the local deadline passes without a successful
// renewal. The local deadline is measured from before the renewal request was
// sent, so it can only be earlier than the database's own expiry.
func Run(ctx context.Context, db lease.DB, cfg Config, work func(ctx context.Context, g lease.Grant)) {
	if cfg.Retry == 0 {
		cfg.Retry = cfg.TTL / 3
	}
	for ctx.Err() == nil {
		if fault.Frozen() {
			sleep(ctx, cfg.Retry)
			continue
		}
		sent := time.Now()
		g, ok, err := lease.Acquire(ctx, db, cfg.Name, cfg.Holder, cfg.TTL)
		if err != nil || !ok {
			if err != nil && ctx.Err() == nil {
				slog.Warn("lease acquire failed", "lease", cfg.Name, "err", err)
			}
			sleep(ctx, cfg.Retry)
			continue
		}
		hold(ctx, db, cfg, g, sent.Add(cfg.TTL), work)
	}
}

func hold(ctx context.Context, db lease.DB, cfg Config, g lease.Grant, deadline time.Time, work func(context.Context, lease.Grant)) {
	if cfg.OnChange != nil {
		cfg.OnChange(cfg.Name, true, g.Fence)
		defer cfg.OnChange(cfg.Name, false, g.Fence)
	}
	slog.Info("lease won", "lease", cfg.Name, "fence", g.Fence)
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// The watchdog cancels the work when the local deadline passes. Each
	// successful renewal pushes it out; if it has already fired, the renewal
	// came too late to matter and the work is already stopping.
	watchdog := time.AfterFunc(time.Until(deadline), cancel)
	defer watchdog.Stop()

	done := make(chan struct{})
	go func() {
		defer close(done)
		work(wctx, g)
	}()

	tick := time.NewTicker(cfg.TTL / 3)
	defer tick.Stop()
	for {
		select {
		case <-done:
			if ctx.Err() == nil && wctx.Err() == nil {
				// Work returned on its own; give the lease up so another
				// replica need not wait out the TTL.
				rctx, rcancel := context.WithTimeout(context.Background(), 2*time.Second)
				lease.Release(rctx, db, g)
				rcancel()
			}
			return
		case <-wctx.Done():
			slog.Warn("lease deadline passed without a renewal", "lease", cfg.Name, "fence", g.Fence)
			<-done
			return
		case <-tick.C:
			if fault.Frozen() {
				continue
			}
			sent := time.Now()
			rctx, rcancel := context.WithTimeout(wctx, cfg.TTL/3)
			_, ok, err := lease.Renew(rctx, db, g, cfg.TTL)
			rcancel()
			if err != nil || !ok {
				if wctx.Err() == nil {
					slog.Warn("lease lost", "lease", cfg.Name, "fence", g.Fence, "renewed", ok, "err", err)
				}
				cancel()
				<-done
				return
			}
			if !watchdog.Stop() {
				<-done
				return
			}
			watchdog.Reset(time.Until(sent.Add(cfg.TTL)))
		}
	}
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
