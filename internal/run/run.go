// Package run holds the start-up plumbing the binaries share: signals,
// database, metrics endpoint and version reporting.
package run

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/telemetry"
)

// Version is set at build time with -ldflags "-X .../internal/run.Version=...".
var Version = "dev"

func Context() (context.Context, context.CancelFunc) {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	return signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
}

func Env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// Database opens the pool and applies the schema, retrying while Postgres is
// still starting, which in a fresh cluster it usually is.
func Database(ctx context.Context, url string, maxConns int32) (*pgxpool.Pool, error) {
	var lastErr error
	for i := 0; i < 60 && ctx.Err() == nil; i++ {
		pool, err := store.Open(ctx, url, maxConns)
		if err == nil {
			if err = pool.Ping(ctx); err == nil {
				if err = store.Migrate(ctx, pool); err == nil {
					return pool, nil
				}
			}
			pool.Close()
		}
		lastErr = err
		slog.Warn("database not ready", "err", err)
		time.Sleep(2 * time.Second)
	}
	return nil, errors.Join(lastErr, ctx.Err())
}

// Serve runs h until ctx ends, then shuts down with a grace period.
func Serve(ctx context.Context, addr string, h http.Handler) error {
	srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 5 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(sctx)
	}
}

// Ops is the operational mux: metrics, liveness and readiness.
func Ops(component string, ready func(context.Context) error) *http.ServeMux {
	telemetry.BuildInfo.WithLabelValues(Version, component).Set(1)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := ready(ctx); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ok"))
	})
	return mux
}
