// Package telemetry owns every metric Atlas exports, so dashboards, SLO rules
// and the release gate all read names defined in one place.
package telemetry

import (
	"context"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

// Buckets are dense between 5 ms and 500 ms, where the submit path's p99
// target sits, so a histogram quantile there is not an interpolation across
// one wide bucket.
var latencyBuckets = []float64{.001, .0025, .005, .01, .02, .03, .05, .075, .1, .125, .15, .2, .25, .3, .4, .5, .75, 1, 2, 5}

var (
	APIRequests = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "atlas_api_request_seconds", Help: "Submit, get and cancel latency at the API, by route and status code.",
		Buckets: latencyBuckets,
	}, []string{"route", "code"})
	Shed = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "atlas_api_shed_total", Help: "Requests refused to protect the control plane, by reason.",
	}, []string{"reason"})
	AdmissionRound = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "atlas_admission_round_seconds", Help: "Duration of one admission round.", Buckets: latencyBuckets,
	})
	AdmissionWait = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "atlas_admission_wait_seconds", Help: "Time from submission to admission.",
		Buckets: prometheus.ExponentialBuckets(0.05, 2, 16),
	})
	Admitted = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "atlas_admitted_total", Help: "Jobs admitted, by tenant.",
	}, []string{"tenant"})
	Reconcile = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "atlas_reconcile_seconds", Help: "Time from admission to the workload object existing in Kubernetes.",
		Buckets: latencyBuckets,
	}, []string{"shard"})
	Transitions = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "atlas_transitions_total", Help: "Lifecycle moves applied, by target state.",
	}, []string{"to"})
	ReconcileOps = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "atlas_reconcile_ops_total", Help: "Reconciler writes to Kubernetes or Postgres, by result. The release gate's error ratio.",
	}, []string{"result"})
	GateDecisions = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "atlas_gate_decisions_total", Help: "Release gate verdicts, by decision.",
	}, []string{"decision"})
	// The release gate's latency signal: a canary owns this time end to end,
	// unlike admission-to-object time, which is mostly waiting for a pass.
	Write = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "atlas_write_seconds", Help: "Time one reconciler write takes, from deciding to write to the answer.",
		Buckets: latencyBuckets,
	})
	FenceRejects = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "atlas_fence_rejections_total", Help: "Writes refused because the writer's fence was stale, by where they were refused.",
	}, []string{"at"})
	LeaseHeld = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "atlas_lease_held", Help: "1 while this replica holds the lease.",
	}, []string{"lease"})
	JobsByState = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "atlas_jobs", Help: "Jobs by lifecycle state, read from Postgres.",
	}, []string{"state"})
	QueueDepth = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "atlas_queue_depth", Help: "Queued jobs across tenants, as last read by the API.",
	})
	BuildInfo = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "atlas_build_info", Help: "Always 1; carries the running version.",
	}, []string{"version", "component"})
)

func init() {
	prometheus.MustRegister(ReconcileOps, Write, GateDecisions, APIRequests, Shed, AdmissionRound, AdmissionWait, Admitted, Reconcile,
		Transitions, FenceRejects, LeaseHeld, JobsByState, QueueDepth, BuildInfo)
}

// AdmissionObserver adapts the admitter's callbacks to these metrics.
type AdmissionObserver struct{}

func (AdmissionObserver) Round(d time.Duration, admitted, blocked int) {
	AdmissionRound.Observe(d.Seconds())
}

func (AdmissionObserver) Admitted(tenant string, wait time.Duration) {
	Admitted.WithLabelValues(tenant).Inc()
	AdmissionWait.Observe(wait.Seconds())
}

// LeaseChange records lease ownership for leader.Config.OnChange.
func LeaseChange(name string, held bool, _ int64) {
	v := 0.0
	if held {
		v = 1
	}
	LeaseHeld.WithLabelValues(name).Set(v)
}

// Tracing exports spans over OTLP when OTEL_EXPORTER_OTLP_ENDPOINT is set and
// does nothing otherwise, so local runs need no collector.
func Tracing(ctx context.Context, service, version string) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" {
		return func(context.Context) error { return nil }, nil
	}
	exp, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, err
	}
	res := resource.NewSchemaless(semconv.ServiceName(service), semconv.ServiceVersion(version))
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(0.1))),
	)
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}
