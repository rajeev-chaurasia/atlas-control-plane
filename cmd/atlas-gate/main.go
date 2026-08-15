// Command atlas-gate watches the Atlas Argo CD Application. While a canary
// runs it evaluates the canary's SLOs against the stable track, ends a canary
// that fails hard at once, and at the end of the soak promotes or rolls back.
// A canary still undecided after its deadline is rolled back.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/gate"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/release"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/run"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/telemetry"
)

func main() {
	prom := flag.String("prometheus", "http://kube-prometheus-stack-prometheus.monitoring:9090", "Prometheus URL")
	appNS := flag.String("app-namespace", "argocd", "namespace of the Argo CD Application")
	appName := flag.String("app", "atlas", "Argo CD Application name")
	soak := flag.Duration("soak", 5*time.Minute, "how long a canary must run before it can be promoted")
	deadline := flag.Duration("deadline", 15*time.Minute, "roll back a canary still undecided after this long")
	every := flag.Duration("every", 15*time.Second, "evaluation interval")
	ops := flag.String("ops", ":9090", "metrics address")
	blind := flag.Bool("blind", false, "negative control: promote every canary at the end of its soak without looking")
	kubeconfig := flag.String("kubeconfig", os.Getenv("KUBECONFIG"), "kubeconfig; in-cluster when empty")
	flag.Parse()

	ctx, cancel := run.Context()
	defer cancel()
	var cfg *rest.Config
	var err error
	if *kubeconfig == "" {
		cfg, err = rest.InClusterConfig()
	} else {
		cfg, err = clientcmd.BuildConfigFromFlags("", *kubeconfig)
	}
	if err != nil {
		slog.Error("kube config", "err", err)
		os.Exit(1)
	}
	app := release.New(dynamic.NewForConfigOrDie(cfg), *appNS, *appName)
	p := gate.HTTPProm{URL: *prom}
	go run.Serve(ctx, *ops, run.Ops("gate", func(context.Context) error { return nil }))

	t := time.NewTicker(*every)
	defer t.Stop()
	for ctx.Err() == nil {
		if err := step(ctx, app, p, *soak, *deadline, *blind); err != nil {
			slog.Warn("gate step", "err", err)
		}
		select {
		case <-ctx.Done():
		case <-t.C:
		}
	}
}

func step(ctx context.Context, app *release.App, p gate.Prom, soak, deadline time.Duration, blind bool) error {
	st, err := app.State(ctx)
	if err != nil || !st.Canary {
		return err
	}
	age := time.Since(st.Started)
	v, err := gate.Evaluate(ctx, p, gate.Default, age >= soak)
	if err != nil {
		return err
	}
	if blind {
		v = gate.Verdict{Final: age >= soak, Promote: true, Reasons: []string{"blind gate"}, Measured: v.Measured}
	}
	if !v.Final && age > deadline {
		v.Final, v.Reasons = true, append(v.Reasons, fmt.Sprintf("undecided after %s", deadline))
	}
	if !v.Final {
		return nil
	}
	rec, _ := json.Marshal(map[string]any{"release": st.ReleaseID, "tag": st.CanaryTag, "age_seconds": int(age.Seconds()), "verdict": v})
	if v.Promote {
		telemetry.GateDecisions.WithLabelValues("promote").Inc()
		slog.Info("promote", "record", string(rec))
		return app.Promote(ctx, st)
	}
	telemetry.GateDecisions.WithLabelValues("rollback").Inc()
	slog.Info("rollback", "record", string(rec))
	return app.Rollback(ctx, st, v.Reasons)
}
