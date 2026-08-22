// Command atlas-chaos injects failures one at a time while background work
// runs, and records for each whether Atlas recovered without anyone touching
// it, and how long that took. It runs from an operator's machine because
// node failures are injected by deleting the node's VM.
//
// Recovery is judged from outside Atlas: every shard and the admission lease
// held again, a probe job submitted after the fault running to success, and
// the condition specific to the fault (the killed workload's job retried to
// success, a bad release rolled back with the stable track untouched).
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/yaml"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/release"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/run"
)

type Injection struct {
	ID         int       `json:"id"`
	Category   string    `json:"category"`
	Kind       string    `json:"kind"`
	Target     string    `json:"target"`
	Injected   time.Time `json:"injected_at"`
	FaultEnded time.Time `json:"fault_ended_at"`
	Recovered  bool      `json:"recovered"`
	RecoveredS float64   `json:"recovery_seconds"`
	Detail     string    `json:"detail"`
	Checks     []string  `json:"checks"`
}

type tenant struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

type harness struct {
	kube     kubernetes.Interface
	app      *release.App
	zone     string
	project  string
	version  string
	tenants  []tenant
	image    string
	timeout  time.Duration
	rtimeout time.Duration
	pgPass   string
	blind    bool
}

func main() {
	kubeconfig := flag.String("kubeconfig", os.Getenv("HOME")+"/.kube/config", "kubeconfig")
	tenantsFile := flag.String("tenants", "var/tenants-gke.yaml", "tenants file")
	out := flag.String("out", "evidence/chaos/injections.jsonl", "results, one JSON line per injection")
	project := flag.String("project", "", "GCP project, for node VM deletion")
	zone := flag.String("zone", "us-central1-a", "zone of the nodes")
	version := flag.String("version", "", "stable image tag; fault images are this tag with a -fault-NAME suffix")
	only := flag.String("only", "", "comma list of categories to run (pod,node,dependency,release)")
	blind := flag.Bool("blind", false, "negative control: expect the gate to be replaced by one that promotes anything")
	reps := flag.Int("reps", 0, "override the number of each kind; 0 uses the plan")
	image := flag.String("image", "busybox:1.36", "background workload image; it must have sleep")
	flag.Parse()

	ctx, cancel := run.Context()
	defer cancel()
	cfg, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)
	check(err)
	h := &harness{
		kube: kubernetes.NewForConfigOrDie(cfg), app: release.New(dynamic.NewForConfigOrDie(cfg), "argocd", "atlas"),
		zone: *zone, project: *project, version: *version, image: *image,
		timeout: 8 * time.Minute, rtimeout: 15 * time.Minute, blind: *blind,
	}
	raw, err := os.ReadFile(*tenantsFile)
	check(err)
	check(yaml.Unmarshal(raw, &h.tenants))
	sec, err := h.kube.CoreV1().Secrets("atlas-system").Get(ctx, "atlas-pg-app", metav1.GetOptions{})
	check(err)
	h.pgPass = string(sec.Data["password"])

	plan := h.plan(*only, *reps)
	slog.Info("chaos plan", "injections", len(plan), "blind", *blind)
	f, err := os.OpenFile(*out, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	check(err)
	defer f.Close()

	bg, stopBG := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); h.background(bg) }()
	for i, step := range plan {
		if ctx.Err() != nil {
			break
		}
		inj := Injection{ID: i + 1, Category: step.category, Kind: step.kind}
		slog.Info("inject", "id", inj.ID, "kind", inj.Kind)
		step.run(h, ctx, &inj)
		b, _ := json.Marshal(inj)
		f.Write(append(b, '\n'))
		slog.Info("result", "id", inj.ID, "kind", inj.Kind, "recovered", inj.Recovered, "seconds", inj.RecoveredS, "detail", inj.Detail)
		time.Sleep(30 * time.Second)
	}
	stopBG()
	wg.Wait()
}

type step struct {
	category, kind string
	run            func(*harness, context.Context, *Injection)
}

func (h *harness) plan(only string, reps int) []step {
	n := func(d int) int {
		if reps > 0 {
			return reps
		}
		return d
	}
	var p []step
	add := func(cat, kind string, count int, fn func(*harness, context.Context, *Injection)) {
		if only != "" && !strings.Contains(","+only+",", ","+cat+",") {
			return
		}
		for i := 0; i < n(count); i++ {
			p = append(p, step{cat, kind, fn})
		}
	}
	add("pod", "controller_pod_kill", 4, (*harness).killControllerPod)
	add("pod", "api_pod_kill", 4, (*harness).killAPIPod)
	add("pod", "workload_pod_kill", 4, (*harness).killWorkloadPod)
	add("node", "system_node_with_postgres_primary", 3, (*harness).deletePrimaryNode)
	add("node", "system_node_with_admission_leader", 3, (*harness).deleteLeaderNode)
	add("node", "work_node", 6, (*harness).deleteWorkNode)
	add("dependency", "postgres_primary_kill", 4, (*harness).killPrimary)
	add("dependency", "postgres_outage_60s", 4, (*harness).postgresOutage)
	add("dependency", "dns_outage_60s", 4, (*harness).dnsOutage)
	for _, fault := range []string{"crash", "slow", "errors", "unready"} {
		fault := fault
		add("release", "bad_release_"+fault, 3, func(h *harness, ctx context.Context, inj *Injection) { h.badRelease(ctx, inj, fault) })
	}
	// Interleave categories, so a slow drift in the cluster does not land on
	// one category only.
	rand.New(rand.NewPCG(1, 2)).Shuffle(len(p), func(i, j int) { p[i], p[j] = p[j], p[i] })
	return p
}

// background submits a steady stream of short real jobs to the work nodes,
// so every fault lands on a control plane that is doing work.
func (h *harness) background(ctx context.Context) {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	i := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		i++
		tn := h.tenants[rand.IntN(len(h.tenants))]
		secs := 20 + rand.IntN(40)
		h.submit(ctx, tn, fmt.Sprintf("bg-%d-%d", time.Now().Unix(), i), secs)
	}
}

func (h *harness) submit(ctx context.Context, tn tenant, key string, secs int) (string, int) {
	var id string
	code := 0
	h.withForward(ctx, "svc/atlas-api", 80, func(port int) {
		body, _ := json.Marshal(map[string]any{
			"kind": "training", "name": "chaos", "idempotency_key": key, "gpus": 0, "image": h.image,
			"command": []string{"sleep", fmt.Sprint(secs)}, "cpu_millis": 50, "memory_mib": 32, "max_attempts": 5,
		})
		req, _ := http.NewRequestWithContext(ctx, "POST", fmt.Sprintf("http://127.0.0.1:%d/v1/jobs", port), bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+tn.Token)
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		if err != nil {
			return
		}
		defer resp.Body.Close()
		code = resp.StatusCode
		var v struct{ ID string }
		json.NewDecoder(resp.Body).Decode(&v)
		id = v.ID
	})
	return id, code
}

// withForward runs fn against a fresh port-forward. A forward dies with the
// pod it picked, so one per call is what survives the faults being injected.
func (h *harness) withForward(ctx context.Context, target string, remote int, fn func(port int)) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	cmd := exec.CommandContext(ctx, "kubectl", "-n", "atlas-system", "port-forward", target, fmt.Sprintf("%d:%d", port, remote))
	if err := cmd.Start(); err != nil {
		return
	}
	defer func() { cmd.Process.Kill(); cmd.Wait() }()
	for i := 0; i < 40; i++ {
		if c, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 200*time.Millisecond); err == nil {
			c.Close()
			fn(port)
			return
		}
		time.Sleep(150 * time.Millisecond)
	}
}

func (h *harness) db(ctx context.Context, fn func(*pgx.Conn) error) error {
	var out error = fmt.Errorf("database unreachable")
	h.withForward(ctx, "svc/atlas-pg-rw", 5432, func(port int) {
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		conn, err := pgx.Connect(cctx, fmt.Sprintf("postgres://atlas:%s@127.0.0.1:%d/atlas?sslmode=require", h.pgPass, port))
		if err != nil {
			out = err
			return
		}
		defer conn.Close(ctx)
		out = fn(conn)
	})
	return out
}

// healthy is the recovery condition every fault shares.
func (h *harness) healthy(ctx context.Context) (bool, string) {
	var held int
	err := h.db(ctx, func(c *pgx.Conn) error {
		return c.QueryRow(ctx, `SELECT count(*) FROM leases WHERE holder IS NOT NULL AND expires_at > clock_timestamp()
			AND (name = 'admission' OR name LIKE 'shard-%')`).Scan(&held)
	})
	if err != nil {
		return false, "database: " + err.Error()
	}
	if held < 17 {
		return false, fmt.Sprintf("%d of 17 leases held", held)
	}
	return true, ""
}

// await polls cond until it holds or the timeout passes. A probe job is
// submitted once the API accepts again, and must succeed as part of it.
func (h *harness) await(ctx context.Context, inj *Injection, timeout time.Duration, extra func(context.Context) (bool, string)) {
	start := inj.FaultEnded
	if start.IsZero() {
		start = inj.Injected
	}
	probe := ""
	deadline := start.Add(timeout)
	last := ""
	for time.Now().Before(deadline) && ctx.Err() == nil {
		ok, why := h.healthy(ctx)
		if ok && probe == "" {
			id, code := h.submit(ctx, h.tenants[1], fmt.Sprintf("probe-%d-%d", inj.ID, time.Now().UnixNano()), 1)
			if code == 201 {
				probe = id
			} else {
				ok, why = false, fmt.Sprintf("probe submit returned %d", code)
			}
		}
		if ok && probe != "" {
			var st string
			h.db(ctx, func(c *pgx.Conn) error {
				return c.QueryRow(ctx, `SELECT state FROM specs WHERE id = $1`, probe).Scan(&st)
			})
			if st != "SUCCEEDED" {
				ok, why = false, "probe job "+st
			}
		}
		if ok && extra != nil {
			ok, why = extra(ctx)
		}
		if ok {
			inj.Recovered = true
			inj.RecoveredS = time.Since(start).Round(100 * time.Millisecond).Seconds()
			inj.Checks = append(inj.Checks, "leases held", "probe job succeeded")
			return
		}
		last = why
		time.Sleep(5 * time.Second)
	}
	inj.Detail = "not recovered: " + last
}

func (h *harness) pods(ctx context.Context, selector string) []corev1.Pod {
	l, err := h.kube.CoreV1().Pods("atlas-system").List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil
	}
	var out []corev1.Pod
	for _, p := range l.Items {
		if p.DeletionTimestamp == nil && p.Status.Phase == corev1.PodRunning {
			out = append(out, p)
		}
	}
	return out
}

func (h *harness) killPod(ctx context.Context, inj *Injection, selector string) {
	ps := h.pods(ctx, selector)
	if len(ps) == 0 {
		inj.Detail = "no pod to kill"
		return
	}
	p := ps[rand.IntN(len(ps))]
	zero := int64(0)
	inj.Target, inj.Injected = p.Name, time.Now()
	h.kube.CoreV1().Pods("atlas-system").Delete(ctx, p.Name, metav1.DeleteOptions{GracePeriodSeconds: &zero})
	h.await(ctx, inj, h.timeout, nil)
}

func (h *harness) killControllerPod(ctx context.Context, inj *Injection) {
	h.killPod(ctx, inj, "app.kubernetes.io/name=atlas-controller")
}

func (h *harness) killAPIPod(ctx context.Context, inj *Injection) {
	h.killPod(ctx, inj, "app.kubernetes.io/name=atlas-api")
}

// killWorkloadPod kills a running tenant pod. The attempt fails, and Atlas must
// retry the job to success through a new attempt.
func (h *harness) killWorkloadPod(ctx context.Context, inj *Injection) {
	l, err := h.kube.CoreV1().Pods("").List(ctx, metav1.ListOptions{LabelSelector: "atlas.dev/managed=true", FieldSelector: "status.phase=Running"})
	if err != nil || len(l.Items) == 0 {
		inj.Detail = "no workload pod running"
		return
	}
	p := l.Items[rand.IntN(len(l.Items))]
	job := p.Labels["atlas.dev/job"]
	zero := int64(0)
	inj.Target, inj.Injected = p.Namespace+"/"+p.Name, time.Now()
	h.kube.CoreV1().Pods(p.Namespace).Delete(ctx, p.Name, metav1.DeleteOptions{GracePeriodSeconds: &zero})
	h.await(ctx, inj, h.timeout, h.jobSucceededAfterRetry(job))
}

func (h *harness) jobSucceededAfterRetry(job string) func(context.Context) (bool, string) {
	return func(ctx context.Context) (bool, string) {
		var st string
		var attempt int
		h.db(ctx, func(c *pgx.Conn) error {
			return c.QueryRow(ctx, `SELECT state, attempt FROM specs WHERE id = $1`, job).Scan(&st, &attempt)
		})
		if st == "SUCCEEDED" && attempt >= 2 {
			return true, ""
		}
		return false, fmt.Sprintf("victim job %s attempt %d", st, attempt)
	}
}

func (h *harness) deleteVM(ctx context.Context, inj *Injection, node string) {
	inj.Target, inj.Injected = node, time.Now()
	out, err := exec.CommandContext(ctx, "gcloud", "compute", "instances", "delete", node, "--zone", h.zone,
		"--project", h.project, "--quiet").CombinedOutput()
	if err != nil {
		inj.Detail = "delete failed: " + strings.TrimSpace(string(out))
	}
}

func (h *harness) nodeOf(ctx context.Context, selector string) string {
	ps := h.pods(ctx, selector)
	if len(ps) == 0 {
		return ""
	}
	return ps[0].Spec.NodeName
}

func (h *harness) deletePrimaryNode(ctx context.Context, inj *Injection) {
	n := h.nodeOf(ctx, "cnpg.io/cluster=atlas-pg,role=primary")
	if n == "" {
		inj.Detail = "no primary found"
		return
	}
	h.deleteVM(ctx, inj, n)
	h.await(ctx, inj, h.timeout, nil)
}

func (h *harness) deleteLeaderNode(ctx context.Context, inj *Injection) {
	var holder string
	h.db(ctx, func(c *pgx.Conn) error {
		return c.QueryRow(ctx, `SELECT holder FROM leases WHERE name = 'admission'`).Scan(&holder)
	})
	p, err := h.kube.CoreV1().Pods("atlas-system").Get(ctx, holder, metav1.GetOptions{})
	if err != nil {
		inj.Detail = "admission leader pod not found"
		return
	}
	h.deleteVM(ctx, inj, p.Spec.NodeName)
	h.await(ctx, inj, h.timeout, nil)
}

// deleteWorkNode removes a node running tenant work; every job that was on
// it must be retried to success.
func (h *harness) deleteWorkNode(ctx context.Context, inj *Injection) {
	nodes, err := h.kube.CoreV1().Nodes().List(ctx, metav1.ListOptions{LabelSelector: "atlas.dev/pool=work"})
	if err != nil || len(nodes.Items) == 0 {
		inj.Detail = "no work node"
		return
	}
	n := nodes.Items[rand.IntN(len(nodes.Items))].Name
	l, _ := h.kube.CoreV1().Pods("").List(ctx, metav1.ListOptions{LabelSelector: "atlas.dev/managed=true", FieldSelector: "spec.nodeName=" + n})
	var victims []string
	for _, p := range l.Items {
		if p.Status.Phase == corev1.PodRunning {
			victims = append(victims, p.Labels["atlas.dev/job"])
		}
	}
	h.deleteVM(ctx, inj, n)
	inj.Detail = fmt.Sprintf("%d jobs running on the node", len(victims))
	h.await(ctx, inj, h.timeout, func(ctx context.Context) (bool, string) {
		var open int
		err := h.db(ctx, func(c *pgx.Conn) error {
			return c.QueryRow(ctx, `SELECT count(*) FROM specs WHERE id = ANY($1) AND state <> 'SUCCEEDED'`, victims).Scan(&open)
		})
		if err != nil || open > 0 {
			return false, fmt.Sprintf("%d of %d displaced jobs not yet succeeded", open, len(victims))
		}
		return true, ""
	})
}

func (h *harness) killPrimary(ctx context.Context, inj *Injection) {
	h.killPod(ctx, inj, "cnpg.io/cluster=atlas-pg,role=primary")
}

// postgresOutage hibernates the whole Postgres cluster for a minute: every
// instance is shut down, then brought back from its volumes.
func (h *harness) postgresOutage(ctx context.Context, inj *Injection) {
	inj.Target, inj.Injected = "atlas-pg", time.Now()
	h.annotateCluster(ctx, "on")
	time.Sleep(60 * time.Second)
	h.annotateCluster(ctx, "off")
	inj.FaultEnded = time.Now()
	h.await(ctx, inj, h.timeout, nil)
}

func (h *harness) annotateCluster(ctx context.Context, v string) {
	exec.CommandContext(ctx, "kubectl", "-n", "atlas-system", "annotate", "cluster.postgresql.cnpg.io/atlas-pg",
		"cnpg.io/hibernation="+v, "--overwrite").Run()
}

// dnsOutage scales cluster DNS to zero for a minute. Connections Atlas
// already holds survive; anything that must resolve a name, such as a
// reconnect after the database moved, fails until DNS returns.
func (h *harness) dnsOutage(ctx context.Context, inj *Injection) {
	inj.Target, inj.Injected = "kube-system/kube-dns", time.Now()
	scale := func(n int32) {
		b, _ := json.Marshal(map[string]any{"spec": map[string]any{"replicas": n}})
		h.kube.AppsV1().Deployments("kube-system").Patch(ctx, "kube-dns", types.MergePatchType, b, metav1.PatchOptions{})
		h.kube.AppsV1().Deployments("kube-system").Patch(ctx, "kube-dns-autoscaler", types.MergePatchType,
			[]byte(fmt.Sprintf(`{"spec":{"replicas":%d}}`, min(n, 1))), metav1.PatchOptions{})
	}
	scale(0)
	time.Sleep(60 * time.Second)
	scale(2)
	inj.FaultEnded = time.Now()
	h.await(ctx, inj, h.timeout, nil)
}

// badRelease starts a canary of a deliberately broken image and recovers
// only if the gate rolls it back and the stable track is left as it was.
func (h *harness) badRelease(ctx context.Context, inj *Injection, fault string) {
	before, err := h.app.State(ctx)
	if err != nil {
		inj.Detail = err.Error()
		return
	}
	tag := h.version + "-fault-" + fault
	id := fmt.Sprintf("chaos-%d-%s", inj.ID, fault)
	inj.Target, inj.Injected = tag, time.Now()
	if err := h.app.Start(ctx, tag, id); err != nil {
		inj.Detail = err.Error()
		return
	}
	h.await(ctx, inj, h.rtimeout, func(ctx context.Context) (bool, string) {
		st, err := h.app.State(ctx)
		if err != nil {
			return false, err.Error()
		}
		if st.Canary {
			return false, "canary still running"
		}
		if !strings.HasPrefix(st.Decision, "rollback:"+id) {
			return false, "decision " + st.Decision
		}
		if st.StableTag != before.StableTag {
			return false, "stable tag changed to " + st.StableTag
		}
		if _, err := h.kube.AppsV1().Deployments("atlas-system").Get(ctx, "atlas-controller-canary", metav1.GetOptions{}); err == nil {
			return false, "canary deployment still present"
		}
		inj.Detail = st.Decision
		return true, ""
	})
	if h.blind {
		// The negative control's gate promotes anything. Put the stable
		// tag back so the next injection starts from a healthy release.
		if st, err := h.app.State(ctx); err == nil && st.StableTag != before.StableTag {
			inj.Detail = "promoted by the blind gate: " + st.Decision
			h.app.Restore(ctx, before.StableTag)
		}
	}
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
