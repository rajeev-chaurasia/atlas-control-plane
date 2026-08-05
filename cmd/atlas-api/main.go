// Command atlas-api serves the tenant API.
package main

import (
	"flag"
	"log/slog"
	"net/http"
	"os"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/api"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/run"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/telemetry"
)

func main() {
	listen := flag.String("listen", ":8080", "tenant API address")
	ops := flag.String("ops", ":9090", "metrics and health address")
	db := flag.String("db", run.Env("ATLAS_DATABASE_URL", "postgres:///atlas?sslmode=disable"), "Postgres URL")
	conns := flag.Int("db-conns", 32, "Postgres connections")
	inflight := flag.Int("max-inflight", 128, "concurrent requests allowed to reach the database")
	queued := flag.Int("max-queued", 20000, "queued jobs across all tenants before submissions are shed")
	depthEvery := flag.Duration("depth-every", 250*time.Millisecond, "how often to re-read the global queue depth")
	backpressure := flag.Bool("backpressure", true, "shed load; false only for the negative control")
	flag.Parse()

	ctx, cancel := run.Context()
	defer cancel()
	shutdown, err := telemetry.Tracing(ctx, "atlas-api", run.Version)
	if err != nil {
		slog.Error("tracing", "err", err)
		os.Exit(1)
	}
	defer shutdown(ctx)
	pool, err := run.Database(ctx, *db, int32(*conns))
	if err != nil {
		slog.Error("database", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	s := &store.Store{Pool: pool}
	srv := api.New(s, api.Config{MaxInflight: *inflight, MaxQueued: *queued, DepthEvery: *depthEvery, Backpressure: *backpressure})
	go srv.WatchDepth(ctx)
	go func() {
		if err := run.Serve(ctx, *ops, run.Ops("api", pool.Ping)); err != nil && err != http.ErrServerClosed {
			slog.Error("ops server", "err", err)
		}
	}()
	slog.Info("atlas-api listening", "addr", *listen, "version", run.Version)
	if err := run.Serve(ctx, *listen, otelhttp.NewHandler(srv.Handler(), "atlas-api")); err != nil && err != http.ErrServerClosed {
		slog.Error("api server", "err", err)
		os.Exit(1)
	}
}
