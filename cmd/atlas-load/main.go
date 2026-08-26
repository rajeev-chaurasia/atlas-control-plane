// Command atlas-load drives the evidence runs. It submits jobs open loop, so
// a slow API does not slow the offered load down and hide its own latency,
// over both transports, and writes every request and a once-a-second
// timeline of job states as raw CSV. Summaries are computed from those files
// by script/validate_evidence, never by this program.
package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/yaml"

	atlasv1 "github.com/rajeev-chaurasia/atlas-control-plane/gen/atlas/v1"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/audit"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/run"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
)

type tenant struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

type config struct {
	Mode          string        `json:"mode"`
	Total         int           `json:"total"`
	Rate          float64       `json:"rate_per_second"`
	Duration      time.Duration `json:"-"`
	DurationS     float64       `json:"duration_seconds"`
	Seed          uint64        `json:"seed"`
	DupRatio      float64       `json:"duplicate_ratio"`
	ZipfS         float64       `json:"zipf_s"`
	RunForMin     time.Duration `json:"-"`
	RunForMax     time.Duration `json:"-"`
	RunForMinS    float64       `json:"run_for_min_seconds"`
	RunForMaxS    float64       `json:"run_for_max_seconds"`
	KillEvery     time.Duration `json:"-"`
	KillEveryS    float64       `json:"kill_every_seconds"`
	Image         string        `json:"image"`
	Tenants       int           `json:"tenants"`
	Outstanding   int           `json:"max_outstanding"`
	Drain         time.Duration `json:"-"`
	Label         string        `json:"label"`
	Started       time.Time     `json:"started"`
	SubmitsEnded  time.Time     `json:"submits_ended"`
	Finished      time.Time     `json:"finished"`
	AllTerminal   bool          `json:"all_terminal"`
	Transports    []string      `json:"transports"`
	Version       string        `json:"load_version"`
	InferenceFrac float64       `json:"inference_fraction"`
}

type result struct {
	offset    time.Duration
	latency   time.Duration
	tenant    string
	transport string
	code      string
	job       string
	replay    bool
	key       string
}

func main() {
	var c config
	tenantsFile := flag.String("tenants", "/tenants/tenants.yaml", "tenants file with tokens")
	httpURL := flag.String("http", "http://atlas-api.atlas-system", "HTTP API base URL")
	grpcAddr := flag.String("grpc", "atlas-api.atlas-system:9000", "gRPC API address")
	db := flag.String("db", run.Env("ATLAS_DATABASE_URL", ""), "Postgres URL, for the state timeline")
	out := flag.String("out", "/out", "output directory")
	flag.StringVar(&c.Mode, "mode", "ownership", "ownership: submit -total jobs and wait for all to finish; saturation: submit at -rate for -duration")
	flag.IntVar(&c.Total, "total", 15000, "jobs to submit in ownership mode")
	flag.Float64Var(&c.Rate, "rate", 50, "submissions per second")
	flag.DurationVar(&c.Duration, "duration", 10*time.Minute, "saturation mode run time")
	flag.Uint64Var(&c.Seed, "seed", 1, "seed for tenant choice, job mix and run times")
	flag.Float64Var(&c.DupRatio, "dup", 0.05, "fraction of submissions that replay an earlier idempotency key")
	flag.Float64Var(&c.ZipfS, "zipf", 1.1, "tenant skew; larger is more skewed, 0 picks tenants uniformly")
	flag.DurationVar(&c.RunForMin, "run-min", 30*time.Second, "shortest simulated job run time")
	flag.DurationVar(&c.RunForMax, "run-max", 120*time.Second, "longest simulated job run time")
	flag.DurationVar(&c.KillEvery, "kill-every", 0, "delete a random controller pod this often; 0 disables")
	flag.StringVar(&c.Image, "image", "busybox:1.36", "workload image; it must have sleep")
	flag.IntVar(&c.Outstanding, "outstanding", 4000, "requests in flight before the generator itself would block")
	flag.DurationVar(&c.Drain, "drain", 45*time.Minute, "ownership mode: how long to wait for every job to finish")
	flag.Float64Var(&c.InferenceFrac, "inference", 0.05, "fraction of jobs that are inference services, cancelled after their run time")
	flag.StringVar(&c.Label, "label", "", "free-form run label recorded in run.json")
	serve := flag.String("serve", "", "after the run, serve the output directory here until /done is requested")
	record := flag.Bool("record", false, "record every object Atlas writes, for the ownership audit, into objects.jsonl.gz")
	flag.Parse()
	// A run that started from mangled flags would still run, on defaults,
	// and look like evidence.
	if (c.Mode != "ownership" && c.Mode != "saturation") || flag.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "bad arguments: mode %q, left over %q\n", c.Mode, flag.Args())
		os.Exit(2)
	}
	c.DurationS, c.RunForMinS, c.RunForMaxS, c.KillEveryS = c.Duration.Seconds(), c.RunForMin.Seconds(), c.RunForMax.Seconds(), c.KillEvery.Seconds()
	c.Transports, c.Version = []string{"http", "grpc"}, run.Version

	ctx, cancel := run.Context()
	defer cancel()
	raw, err := os.ReadFile(*tenantsFile)
	check(err)
	var ts []tenant
	check(yaml.Unmarshal(raw, &ts))
	c.Tenants = len(ts)
	check(os.MkdirAll(*out, 0o755))

	var pool *pgxpool.Pool
	if *db != "" {
		pool, err = store.Open(ctx, *db, 4)
		check(err)
		defer pool.Close()
	}
	conn, err := grpc.NewClient(*grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	gc := atlasv1.NewJobsClient(conn)
	hc := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 512, MaxConnsPerHost: 1024}}

	g := &gen{c: &c, ts: ts, rng: rand.New(rand.NewPCG(c.Seed, 7)), http: *httpURL, hc: hc, gc: gc}
	if c.ZipfS > 1 {
		g.zipf = rand.NewZipf(g.rng, c.ZipfS, 1, uint64(len(ts)-1))
	}

	// The recorder starts before the first submission, so it sees every
	// object from its creation, including pods deleted once they finish.
	stopRecording := func() error { return nil }
	if *record {
		f, err := os.Create(filepath.Join(*out, "objects.jsonl.gz"))
		check(err)
		zw := gzip.NewWriter(f)
		cfg, err := rest.InClusterConfig()
		check(err)
		cfg.QPS, cfg.Burst = 50, 100
		stop, err := audit.Record(ctx, kubernetes.NewForConfigOrDie(cfg), zw)
		check(err)
		stopRecording = func() error {
			if err := stop(); err != nil {
				return err
			}
			if err := zw.Close(); err != nil {
				return err
			}
			return f.Close()
		}
	}

	c.Started = time.Now().UTC()
	tctx, stopTimeline := context.WithCancel(context.Background())
	var twg sync.WaitGroup
	if pool != nil {
		twg.Add(1)
		go func() { defer twg.Done(); timeline(tctx, pool, c.Started, filepath.Join(*out, "timeline.csv")) }()
	}
	if c.KillEvery > 0 {
		twg.Add(1)
		go func() { defer twg.Done(); killer(tctx, c.KillEvery, c.Started, filepath.Join(*out, "kills.csv")) }()
	}

	results := g.submit(ctx)
	c.SubmitsEnded = time.Now().UTC()
	writeRequests(filepath.Join(*out, "requests.csv"), results)

	if pool != nil {
		c.AllTerminal = g.finish(ctx, pool, results)
	}
	c.Finished = time.Now().UTC()
	stopTimeline()
	twg.Wait()
	check(stopRecording())
	b, _ := json.MarshalIndent(c, "", "  ")
	check(os.WriteFile(filepath.Join(*out, "run.json"), append(b, '\n'), 0o644))
	slog.Info("load done", "requests", len(results), "all_terminal", c.AllTerminal)
	if *serve != "" {
		// The image has no shell or tar, so the collector downloads the
		// files over HTTP and then tells the pod it may exit.
		done := make(chan struct{})
		mux := http.NewServeMux()
		mux.Handle("/files/", http.StripPrefix("/files/", http.FileServer(http.Dir(*out))))
		mux.HandleFunc("/done", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")); close(done) })
		srv := &http.Server{Addr: *serve, Handler: mux}
		go srv.ListenAndServe()
		select {
		case <-done:
		case <-time.After(2 * time.Hour):
		}
		srv.Close()
	}
}

type gen struct {
	c    *config
	ts   []tenant
	rng  *rand.Rand
	zipf *rand.Zipf
	http string
	hc   *http.Client
	gc   atlasv1.JobsClient

	mu   sync.Mutex
	sent []sent
}

type sent struct {
	tenant int
	key    string
	body   map[string]any
}

// next builds the next submission. A replay reuses an earlier submission's
// tenant, key and body exactly, which must return the original job.
func (g *gen) next(i int) sent {
	if len(g.sent) > 0 && g.rng.Float64() < g.c.DupRatio {
		return g.sent[g.rng.IntN(len(g.sent))]
	}
	// Zipf over a shuffled order would be fairer to tenant ids, but a fixed
	// order keeps the heaviest tenants the same across runs with one seed.
	t := g.rng.IntN(len(g.ts))
	if g.zipf != nil {
		t = int(g.zipf.Uint64())
	}
	runFor := g.c.RunForMin + time.Duration(g.rng.Float64()*float64(g.c.RunForMax-g.c.RunForMin))
	gpus := 0
	switch r := g.rng.Float64(); {
	case r < 0.40:
		gpus = 1
	case r < 0.50:
		gpus = 2
	}
	pri := []string{"high", "normal", "normal", "normal", "low", "low"}[g.rng.IntN(6)]
	key := fmt.Sprintf("load-%d-%d", g.c.Seed, i)
	body := map[string]any{
		"kind": "training", "name": "load", "idempotency_key": key, "priority": pri, "gpus": gpus,
		"image": g.c.Image, "command": []string{"sleep", strconv.Itoa(int(runFor.Seconds()))},
		"cpu_millis": 10, "memory_mib": 16,
	}
	if g.rng.Float64() < g.c.InferenceFrac {
		// busybox's httpd answers the readiness probe on /healthz, so the
		// service really becomes available; the generator cancels it once
		// its run time has passed.
		body["kind"], body["name"], body["replicas"], body["gpus"] = "inference", "serve", 1, 0
		body["command"] = []string{"sh", "-c", "mkdir -p /tmp/w && echo ok > /tmp/w/healthz && exec httpd -f -p 8080 -h /tmp/w"}
	}
	s := sent{tenant: t, key: key, body: body}
	g.sent = append(g.sent, s)
	return s
}

func (g *gen) submit(ctx context.Context) []result {
	var (
		mu      sync.Mutex
		results []result
		wg      sync.WaitGroup
	)
	sem := make(chan struct{}, g.c.Outstanding)
	start := time.Now()
	interval := time.Duration(float64(time.Second) / g.c.Rate)
	var dropped atomic.Int64
	for i := 0; ctx.Err() == nil; i++ {
		if g.c.Mode == "ownership" && i >= g.c.Total {
			break
		}
		if g.c.Mode == "saturation" && time.Since(start) >= g.c.Duration {
			break
		}
		// Open loop: each request is due at a fixed time regardless of how
		// long earlier ones took.
		due := start.Add(time.Duration(i) * interval)
		if d := time.Until(due); d > 0 {
			time.Sleep(d)
		}
		s := g.next(i)
		transport := "http"
		if g.rng.IntN(2) == 1 {
			transport = "grpc"
		}
		select {
		case sem <- struct{}{}:
		default:
			// The generator's own limit is far above anything the API
			// should hold open; reaching it is recorded, not hidden.
			dropped.Add(1)
			mu.Lock()
			results = append(results, result{offset: time.Since(start), tenant: g.ts[s.tenant].ID, transport: transport, code: "generator_full", key: s.key})
			mu.Unlock()
			continue
		}
		wg.Add(1)
		go func(s sent, transport string, due time.Time) {
			defer wg.Done()
			defer func() { <-sem }()
			r := g.do(ctx, s, transport)
			r.offset = due.Sub(start)
			mu.Lock()
			results = append(results, r)
			mu.Unlock()
		}(s, transport, due)
	}
	wg.Wait()
	if n := dropped.Load(); n > 0 {
		slog.Warn("generator limit reached", "dropped", n)
	}
	return results
}

func (g *gen) do(ctx context.Context, s sent, transport string) result {
	t := g.ts[s.tenant]
	r := result{tenant: t.ID, transport: transport, key: s.key}
	start := time.Now()
	if transport == "http" {
		b, _ := json.Marshal(s.body)
		req, _ := http.NewRequestWithContext(ctx, "POST", g.http+"/v1/jobs", bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer "+t.Token)
		resp, err := g.hc.Do(req)
		r.latency = time.Since(start)
		if err != nil {
			r.code = "transport_error"
			return r
		}
		defer resp.Body.Close()
		r.code = strconv.Itoa(resp.StatusCode)
		var v struct {
			ID         string `json:"id"`
			Idempotent bool   `json:"idempotent_replay"`
		}
		json.NewDecoder(resp.Body).Decode(&v)
		r.job, r.replay = v.ID, v.Idempotent
		return r
	}
	ps := &atlasv1.Spec{
		Kind: atlasv1.Kind_KIND_TRAINING, Name: s.body["name"].(string), IdempotencyKey: s.key, Gpus: int32(s.body["gpus"].(int)),
		Image: g.c.Image, Command: s.body["command"].([]string), CpuMillis: 10, MemoryMib: 16,
	}
	switch s.body["priority"] {
	case "high":
		ps.Priority = atlasv1.Priority_PRIORITY_HIGH
	case "low":
		ps.Priority = atlasv1.Priority_PRIORITY_LOW
	default:
		ps.Priority = atlasv1.Priority_PRIORITY_NORMAL
	}
	if s.body["kind"] == "inference" {
		ps.Kind, ps.Replicas = atlasv1.Kind_KIND_INFERENCE, 1
	}
	cctx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+t.Token)
	cctx, cancel := context.WithTimeout(cctx, 30*time.Second)
	defer cancel()
	resp, err := g.gc.Submit(cctx, &atlasv1.SubmitRequest{Spec: ps})
	r.latency = time.Since(start)
	r.code = "grpc_" + status.Code(err).String()
	if err == nil {
		r.job, r.replay = resp.Job.Id, resp.Replayed
	}
	return r
}

func writeRequests(path string, rs []result) {
	f, err := os.Create(path)
	check(err)
	defer f.Close()
	w := csv.NewWriter(f)
	w.Write([]string{"offset_ms", "latency_ms", "tenant", "transport", "code", "job", "replay", "key"})
	for _, r := range rs {
		w.Write([]string{
			strconv.FormatFloat(float64(r.offset)/1e6, 'f', 3, 64), strconv.FormatFloat(float64(r.latency)/1e6, 'f', 3, 64),
			r.tenant, r.transport, r.code, r.job, strconv.FormatBool(r.replay), r.key,
		})
	}
	w.Flush()
	check(w.Error())
}

// finish cancels inference services once their run time has passed, since
// they never finish on their own, then waits until every accepted job is in
// a terminal state.
func (g *gen) finish(ctx context.Context, pool *pgxpool.Pool, rs []result) bool {
	deadline := time.Now().Add(g.c.Drain)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		// Inference services past their run time are cancelled through the
		// API, as a tenant would.
		rows, err := pool.Query(ctx, `
			SELECT s.id, s.tenant_id FROM specs s
			 WHERE s.kind = 'inference' AND s.state IN ('RUNNING', 'ADMITTED', 'QUEUED')
			   AND s.submitted_at < clock_timestamp() - make_interval(secs => $1)`, g.c.RunForMax.Seconds())
		if err == nil {
			tok := map[string]string{}
			for _, t := range g.ts {
				tok[t.ID] = t.Token
			}
			for rows.Next() {
				var id, tenant string
				rows.Scan(&id, &tenant)
				req, _ := http.NewRequestWithContext(ctx, "DELETE", g.http+"/v1/jobs/"+id, nil)
				req.Header.Set("Authorization", "Bearer "+tok[tenant])
				if resp, err := g.hc.Do(req); err == nil {
					resp.Body.Close()
				}
			}
			rows.Close()
		}
		var open int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM specs WHERE state NOT IN ('SUCCEEDED', 'FAILED', 'CANCELLED')`).Scan(&open); err == nil {
			slog.Info("draining", "open", open)
			if open == 0 {
				return true
			}
		}
		time.Sleep(10 * time.Second)
	}
	return false
}

func timeline(ctx context.Context, pool *pgxpool.Pool, start time.Time, path string) {
	f, err := os.Create(path)
	check(err)
	defer f.Close()
	w := csv.NewWriter(f)
	defer w.Flush()
	w.Write([]string{"offset_s", "queued", "admitted", "running", "succeeded", "failed", "cancelled", "running_gpus"})
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		var q, a, r, s, fl, c, gpus int
		err := pool.QueryRow(ctx, `
			SELECT count(*) FILTER (WHERE state = 'QUEUED'), count(*) FILTER (WHERE state = 'ADMITTED'),
			       count(*) FILTER (WHERE state = 'RUNNING'), count(*) FILTER (WHERE state = 'SUCCEEDED'),
			       count(*) FILTER (WHERE state = 'FAILED'), count(*) FILTER (WHERE state = 'CANCELLED'),
			       coalesce(sum(gpus) FILTER (WHERE state = 'RUNNING'), 0)
			  FROM specs`).Scan(&q, &a, &r, &s, &fl, &c, &gpus)
		if err == nil {
			off := math.Round(time.Since(start).Seconds()*10) / 10
			w.Write([]string{strconv.FormatFloat(off, 'f', 1, 64), strconv.Itoa(q), strconv.Itoa(a), strconv.Itoa(r),
				strconv.Itoa(s), strconv.Itoa(fl), strconv.Itoa(c), strconv.Itoa(gpus)})
			w.Flush()
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// killer deletes a random controller pod on a fixed period, recording each
// kill, so ownership holds through repeated shard takeovers.
func killer(ctx context.Context, every time.Duration, start time.Time, path string) {
	cfg, err := rest.InClusterConfig()
	check(err)
	kube := kubernetes.NewForConfigOrDie(cfg)
	f, err := os.Create(path)
	check(err)
	defer f.Close()
	w := csv.NewWriter(f)
	defer w.Flush()
	w.Write([]string{"offset_s", "pod"})
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		pods, err := kube.CoreV1().Pods("atlas-system").List(ctx, metav1.ListOptions{LabelSelector: "app.kubernetes.io/name=atlas-controller"})
		if err != nil || len(pods.Items) == 0 {
			continue
		}
		p := pods.Items[rand.IntN(len(pods.Items))]
		grace := int64(0)
		if err := kube.CoreV1().Pods("atlas-system").Delete(ctx, p.Name, metav1.DeleteOptions{GracePeriodSeconds: &grace}); err == nil {
			w.Write([]string{strconv.FormatFloat(time.Since(start).Seconds(), 'f', 1, 64), p.Name})
			w.Flush()
		}
	}
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
