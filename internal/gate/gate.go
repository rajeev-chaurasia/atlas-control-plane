// Package gate decides whether a canary release is promoted or rolled back,
// from Prometheus alone. It never reads Atlas's own database: a release must
// not be able to vouch for itself through state it wrote.
package gate

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// Prom answers an instant query with one scalar. ok is false when the query
// returned no series, which the gate treats as missing evidence, not as zero.
type Prom interface {
	Scalar(ctx context.Context, query string) (v float64, ok bool, err error)
}

type HTTPProm struct {
	URL    string
	Client *http.Client
}

func (p HTTPProm) Scalar(ctx context.Context, q string) (float64, bool, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", p.URL+"/api/v1/query?"+url.Values{"query": {q}}.Encode(), nil)
	if err != nil {
		return 0, false, err
	}
	c := p.Client
	if c == nil {
		c = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := c.Do(req)
	if err != nil {
		return 0, false, err
	}
	defer resp.Body.Close()
	var body struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			Result []struct {
				Value [2]any `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return 0, false, err
	}
	if body.Status != "success" {
		return 0, false, fmt.Errorf("prometheus: %s", body.Error)
	}
	if len(body.Data.Result) == 0 {
		return 0, false, nil
	}
	s, _ := body.Data.Result[0].Value[1].(string)
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) {
		return 0, false, err
	}
	return v, true, nil
}

type Thresholds struct {
	Window string
	// The canary's p99 write latency may exceed the stable track's by this
	// factor, or reach MaxP99Seconds, whichever is larger, before it fails.
	MaxP99Ratio   float64
	MaxP99Seconds float64
	MaxErrorRatio float64
	// MinOps is the evidence the canary must have produced. A canary that did
	// no work has not shown it is healthy.
	MinOps float64
}

var Default = Thresholds{Window: "3m", MaxP99Ratio: 1.5, MaxP99Seconds: 0.25, MaxErrorRatio: 0.02, MinOps: 20}

type Verdict struct {
	Promote  bool               `json:"promote"`
	Final    bool               `json:"final"`
	Reasons  []string           `json:"reasons"`
	Measured map[string]float64 `json:"measured"`
}

func (t Thresholds) queries() map[string]string {
	w := t.Window
	p99 := func(track string) string {
		return fmt.Sprintf(`histogram_quantile(0.99, sum by (le) (rate(atlas_reconcile_seconds_bucket{track=%q}[%s])))`, track, w)
	}
	return map[string]string{
		"canary_up":          `min(up{job="atlas-controller", track="canary"})`,
		"canary_ready":       `sum(kube_deployment_status_replicas_available{namespace="atlas-system", deployment="atlas-controller-canary"})`,
		"canary_restarts":    fmt.Sprintf(`sum(increase(kube_pod_container_status_restarts_total{namespace="atlas-system", pod=~"atlas-controller-canary-.*"}[%s]))`, w),
		"canary_ops":         fmt.Sprintf(`sum(increase(atlas_reconcile_ops_total{track="canary"}[%s]))`, w),
		"canary_errors":      fmt.Sprintf(`sum(increase(atlas_reconcile_ops_total{track="canary", result="error"}[%s]))`, w),
		"canary_p99":         p99("canary"),
		"stable_p99":         p99("stable"),
		"canary_shards_held": `sum(atlas_lease_held{track="canary", lease=~"shard-.*"})`,
	}
}

// Evaluate reads every measurement and judges them. final is true when the
// verdict should be acted on now: a hard failure is final at once, a pass
// only once the soak period is over.
func Evaluate(ctx context.Context, p Prom, t Thresholds, soaked bool) (Verdict, error) {
	v := Verdict{Measured: map[string]float64{}}
	have := map[string]bool{}
	for name, q := range t.queries() {
		x, ok, err := p.Scalar(ctx, q)
		if err != nil {
			return v, fmt.Errorf("%s: %w", name, err)
		}
		if ok {
			v.Measured[name] = x
			have[name] = true
		}
	}
	m := v.Measured
	fail := func(format string, a ...any) { v.Reasons = append(v.Reasons, fmt.Sprintf(format, a...)) }

	// Hard failures: decided immediately, soaked or not.
	if have["canary_restarts"] && m["canary_restarts"] >= 1 {
		fail("canary restarted %.0f times", m["canary_restarts"])
	}
	if have["canary_ops"] && have["canary_errors"] && m["canary_ops"] >= t.MinOps && m["canary_errors"]/m["canary_ops"] > t.MaxErrorRatio {
		fail("canary error ratio %.3f above %.3f", m["canary_errors"]/m["canary_ops"], t.MaxErrorRatio)
	}
	if len(v.Reasons) > 0 {
		v.Final = true
		return v, nil
	}
	if !soaked {
		return v, nil
	}

	// At the end of the soak, every condition must hold on evidence that
	// exists. Missing evidence fails the release.
	if !have["canary_up"] || m["canary_up"] < 1 {
		fail("canary not scraped as up")
	}
	if !have["canary_ready"] || m["canary_ready"] < 1 {
		fail("canary never became available")
	}
	if !have["canary_shards_held"] || m["canary_shards_held"] < 1 {
		fail("canary holds no shard, so it was never exercised")
	}
	if !have["canary_ops"] || m["canary_ops"] < t.MinOps {
		fail("canary made %.0f writes, fewer than the %.0f needed to judge it", m["canary_ops"], t.MinOps)
	}
	if !have["canary_p99"] {
		fail("no canary latency samples")
	} else {
		limit := t.MaxP99Seconds
		if have["stable_p99"] {
			limit = math.Max(limit, m["stable_p99"]*t.MaxP99Ratio)
		}
		if m["canary_p99"] > limit {
			fail("canary p99 %.3fs above limit %.3fs", m["canary_p99"], limit)
		}
	}
	v.Final = true
	v.Promote = len(v.Reasons) == 0
	return v, nil
}
