//go:build fault_slow

package reconcile

import (
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/telemetry"
)

// The release gate judges a canary by this histogram, so the slow release's
// delay has to show up in it, write by write.
func TestWriteLatencyCarriesTheSlowFault(t *testing.T) {
	r := newRig(t)
	rec := r.reconciler("a")
	auth := r.take("a", time.Minute)
	if err := rec.ensureTenants(r.ctx, r.shard); err != nil {
		t.Fatal(err)
	}
	before := sample(t)
	r.admitted("k1")
	if err := rec.Sync(r.ctx, r.shard, auth); err != nil {
		t.Fatal(err)
	}
	after := sample(t)
	n := after.GetSampleCount() - before.GetSampleCount()
	if n == 0 {
		t.Fatal("the create was not observed")
	}
	if per := (after.GetSampleSum() - before.GetSampleSum()) / float64(n); per < 0.6 {
		t.Fatalf("mean write took %.3fs, below the fault's 0.6s", per)
	}
}

func sample(t *testing.T) *dto.Histogram {
	var m dto.Metric
	if err := telemetry.Write.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetHistogram()
}
