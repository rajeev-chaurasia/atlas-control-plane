// Package lease grants exclusive, expiring ownership of a named piece of work
// (the admission loop, or one shard of tenants) and hands out a fence with
// every grant. The fence is what makes a lost lease harmless: every write the
// holder makes, to Postgres or to Kubernetes, carries it, and both refuse a
// fence older than the newest grant.
//
// Every comparison against time uses clock_timestamp(), the database clock at
// the moment the statement runs, never the caller's clock, so a replica with a
// skewed clock cannot decide on its own that someone else's lease has lapsed.
package lease

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type Grant struct {
	Name      string
	Holder    string
	Fence     int64
	ExpiresAt time.Time
}

// Acquire takes the lease if nobody holds it or the holder's lease has
// expired, in one statement, so there is no window between seeing it free and
// taking it. The fence is incremented in the same statement. A holder that
// asks again while it still holds the lease is refused like anyone else: it
// should be renewing, and a fresh grant would invalidate its own fence.
func Acquire(ctx context.Context, db DB, name, holder string, ttl time.Duration) (Grant, bool, error) {
	if _, err := db.Exec(ctx, `INSERT INTO leases (name) VALUES ($1) ON CONFLICT DO NOTHING`, name); err != nil {
		return Grant{}, false, err
	}
	g := Grant{Name: name, Holder: holder}
	err := db.QueryRow(ctx, `
		UPDATE leases
		   SET fence = fence + 1, holder = $2,
		       expires_at = clock_timestamp() + make_interval(secs => $3)
		 WHERE name = $1 AND (holder IS NULL OR expires_at < clock_timestamp())
		RETURNING fence, expires_at`,
		name, holder, ttl.Seconds()).Scan(&g.Fence, &g.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Grant{}, false, nil
	}
	if err != nil {
		return Grant{}, false, err
	}
	return g, true, nil
}

// Renew extends the lease, conditioned on the fence and deliberately not on
// expiry: a holder whose lease lapsed but which nobody took is still the
// holder, because the fence never moved.
func Renew(ctx context.Context, db DB, g Grant, ttl time.Duration) (time.Time, bool, error) {
	var exp time.Time
	err := db.QueryRow(ctx, `
		UPDATE leases SET expires_at = clock_timestamp() + make_interval(secs => $3)
		 WHERE name = $1 AND fence = $2 AND holder IS NOT NULL
		RETURNING expires_at`, g.Name, g.Fence, ttl.Seconds()).Scan(&exp)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, false, nil
	}
	return exp, err == nil, err
}

// Release frees the lease only for the current fence, so a superseded holder
// shutting down cannot free a lease someone else now holds.
func Release(ctx context.Context, db DB, g Grant) (bool, error) {
	tag, err := db.Exec(ctx, `
		UPDATE leases SET holder = NULL, expires_at = NULL
		 WHERE name = $1 AND fence = $2 AND holder IS NOT NULL`, g.Name, g.Fence)
	return tag.RowsAffected() == 1, err
}
