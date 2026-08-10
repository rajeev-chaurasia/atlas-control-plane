package gate

import (
	"context"
	"strings"
	"testing"
)

type fake map[string]float64

func (f fake) Scalar(_ context.Context, q string) (float64, bool, error) {
	for k, v := range f {
		if strings.Contains(q, k) {
			return v, true, nil
		}
	}
	return 0, false, nil
}

// healthy keys on substrings unique to each query.
func healthy() fake {
	return fake{
		`up{job="atlas-controller", track="canary"}`:            1,
		`kube_deployment_status_replicas_available`:             1,
		`kube_pod_container_status_restarts_total`:              0,
		`atlas_reconcile_ops_total{track="canary"}[`:            200,
		`atlas_reconcile_ops_total{track="canary", result="err`: 0,
		`atlas_reconcile_seconds_bucket{track="canary"}`:        0.08,
		`atlas_reconcile_seconds_bucket{track="stable"}`:        0.07,
		`atlas_lease_held{track="canary"`:                       2,
	}
}

func eval(t *testing.T, f fake, soaked bool) Verdict {
	v, err := Evaluate(context.Background(), f, Default, soaked)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestHealthyCanaryPromotesOnlyAfterSoak(t *testing.T) {
	if v := eval(t, healthy(), false); v.Final {
		t.Fatalf("decided before the soak: %+v", v)
	}
	if v := eval(t, healthy(), true); !v.Final || !v.Promote {
		t.Fatalf("healthy canary not promoted: %+v", v)
	}
}

func TestEachBadReleaseIsRolledBack(t *testing.T) {
	cases := map[string]struct {
		mutate func(fake)
		early  bool
	}{
		"crash":  {func(f fake) { f[`kube_pod_container_status_restarts_total`] = 2 }, true},
		"errors": {func(f fake) { f[`atlas_reconcile_ops_total{track="canary", result="err`] = 40 }, true},
		"slow":   {func(f fake) { f[`atlas_reconcile_seconds_bucket{track="canary"}`] = 0.9 }, false},
		"unready": {func(f fake) {
			delete(f, `kube_deployment_status_replicas_available`)
			delete(f, `up{job="atlas-controller", track="canary"}`)
		}, false},
		"idle":        {func(f fake) { f[`atlas_reconcile_ops_total{track="canary"}[`] = 3 }, false},
		"no shard":    {func(f fake) { f[`atlas_lease_held{track="canary"`] = 0 }, false},
		"no evidence": {func(f fake) { delete(f, `atlas_reconcile_seconds_bucket{track="canary"}`) }, false},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			f := healthy()
			c.mutate(f)
			if v := eval(t, f, false); v.Final != c.early {
				t.Fatalf("early final=%v, want %v: %+v", v.Final, c.early, v)
			}
			if v := eval(t, f, true); !v.Final || v.Promote {
				t.Fatalf("bad release promoted: %+v", v)
			}
		})
	}
}

// A canary slower than an absolute floor but within the ratio of a slow
// stable track is not this release's fault.
func TestLatencyIsJudgedAgainstStable(t *testing.T) {
	f := healthy()
	f[`atlas_reconcile_seconds_bucket{track="stable"}`] = 0.4
	f[`atlas_reconcile_seconds_bucket{track="canary"}`] = 0.5
	if v := eval(t, f, true); !v.Promote {
		t.Fatalf("%+v", v)
	}
}
