// Command atlas-controller runs admission and reconciliation. Every replica
// competes for the admission lease and for each shard lease it is configured
// for; whichever holds a lease does that work.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/admitter"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/fault"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/leader"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lease"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lifecycle"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/reconcile"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/run"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/spec"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/telemetry"
)

func main() {
	ops := flag.String("ops", ":9090", "metrics and health address")
	db := flag.String("db", run.Env("ATLAS_DATABASE_URL", "postgres:///atlas?sslmode=disable"), "Postgres URL")
	kubeconfig := flag.String("kubeconfig", os.Getenv("KUBECONFIG"), "kubeconfig; in-cluster config when empty")
	holder := flag.String("holder", run.Env("POD_NAME", hostname()), "this replica's name in lease records")
	systemNS := flag.String("system-namespace", run.Env("POD_NAMESPACE", "atlas-system"), "namespace of the fence ConfigMaps")
	ttl := flag.Duration("lease-ttl", 10*time.Second, "lease time to live")
	admitEvery := flag.Duration("admit-every", 200*time.Millisecond, "admission round interval")
	syncEvery := flag.Duration("sync-every", time.Second, "shard reconcile interval when nothing changes")
	settle := flag.Duration("fence-settle", 2*time.Second, "wait after raising a shard fence before writing")
	startTimeout := flag.Duration("start-timeout", 15*time.Minute, "fail an attempt that has not started after this long")
	maxSlots := flag.Int("max-slots", 2000, "jobs Atlas runs at once across all tenants")
	perTenant := flag.Int("per-tenant", 64, "queued jobs per tenant considered in one admission round")
	shardList := flag.String("shards", "all", "shards this replica competes for, as all or a comma list")
	admit := flag.Bool("admission", true, "compete for the admission lease")
	fencing := flag.Bool("fencing", true, "raise and carry shard fences; false only for the negative control")
	gpuOverride := flag.Int("cluster-gpus", -1, "use this GPU count instead of reading nodes")
	qps := flag.Float64("kube-qps", 200, "Kubernetes client queries per second")
	var tolerations tolerationFlag
	flag.Var(&tolerations, "pod-toleration", "key=value:Effect added to every workload pod; repeatable; evidence runs only")
	nodeSelector := flag.String("pod-node-selector", "", "k=v,k=v added to every workload pod's node selector; evidence runs only")
	flag.Parse()

	ctx, cancel := run.Context()
	defer cancel()
	shutdown, err := telemetry.Tracing(ctx, "atlas-controller", run.Version)
	if err != nil {
		fatal("tracing", err)
	}
	defer shutdown(ctx)

	pool, err := run.Database(ctx, *db, 48)
	if err != nil {
		fatal("database", err)
	}
	defer pool.Close()
	s := &store.Store{Pool: pool}

	cfg, err := kubeConfig(*kubeconfig)
	if err != nil {
		fatal("kube config", err)
	}
	cfg.QPS, cfg.Burst = float32(*qps), int(*qps*2)
	kube, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		fatal("kube client", err)
	}

	rec, factory := reconcile.New(s, kube, reconcile.Config{
		Holder: *holder, SystemNamespace: *systemNS, Interval: *syncEvery, FenceSettle: *settle,
		StartTimeout: *startTimeout, Policy: lifecycle.DefaultPolicy, Fencing: *fencing,
		Placement: reconcile.Placement{Tolerations: tolerations, NodeSelector: parseSelector(*nodeSelector)},
	})
	nodes := informers.NewSharedInformerFactory(kube, 10*time.Minute)
	nodeLister := nodes.Core().V1().Nodes().Lister()
	factory.Start(ctx.Done())
	nodes.Start(ctx.Done())
	nodes.WaitForCacheSync(ctx.Done())

	capacity := func(context.Context) (int, error) {
		if *gpuOverride >= 0 {
			return *gpuOverride, nil
		}
		ns, err := nodeLister.List(labels.Everything())
		if err != nil {
			return 0, err
		}
		total := 0
		for _, n := range ns {
			if n.Spec.Unschedulable || !ready(n) {
				continue
			}
			q := n.Status.Allocatable[reconcile.GPUResource]
			total += int(q.Value())
		}
		return total, nil
	}

	var wg sync.WaitGroup
	if *admit {
		a := &admitter.Admitter{Store: s, Holder: *holder, Policy: lifecycle.DefaultPolicy, Capacity: capacity,
			MaxSlots: *maxSlots, PerTenant: *perTenant, Interval: *admitEvery, Parallel: 16, Observer: telemetry.AdmissionObserver{}}
		wg.Add(1)
		go func() {
			defer wg.Done()
			leader.Run(ctx, pool, leader.Config{Name: "admission", Holder: *holder, TTL: *ttl, OnChange: telemetry.LeaseChange},
				func(ctx context.Context, g lease.Grant) {
					go gauges(ctx, s)
					a.Work(ctx, g)
				})
		}()
	}
	shards, err := parseShards(*shardList)
	if err != nil {
		fatal("shards", err)
	}
	for _, sh := range shards {
		wg.Add(1)
		go func(sh int) {
			defer wg.Done()
			leader.Run(ctx, pool, leader.Config{Name: fmt.Sprintf("shard-%d", sh), Holder: *holder, TTL: *ttl, OnChange: telemetry.LeaseChange},
				rec.Work(sh))
		}(sh)
	}

	fault.Start(ctx)
	ready := func(ctx context.Context) error {
		if !fault.Ready() {
			return fmt.Errorf("not ready")
		}
		return pool.Ping(ctx)
	}
	slog.Info("atlas-controller running", "holder", *holder, "shards", len(shards), "admission", *admit,
		"fencing", *fencing, "version", run.Version, "fault", fault.Name)
	if err := run.Serve(ctx, *ops, run.Ops("controller", ready)); err != nil && err != http.ErrServerClosed {
		slog.Error("ops server", "err", err)
	}
	cancel()
	wg.Wait()
}

// gauges publishes job counts by state while this replica leads admission,
// so exactly one replica reports them.
func gauges(ctx context.Context, s *store.Store) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		rows, err := s.Pool.Query(ctx, `SELECT state, count(*) FROM specs GROUP BY state`)
		if err == nil {
			for _, st := range []lifecycle.State{lifecycle.Queued, lifecycle.Admitted, lifecycle.Running, lifecycle.Succeeded, lifecycle.Failed, lifecycle.Cancelled} {
				telemetry.JobsByState.WithLabelValues(string(st)).Set(0)
			}
			for rows.Next() {
				var st string
				var n int
				if rows.Scan(&st, &n) == nil {
					telemetry.JobsByState.WithLabelValues(st).Set(float64(n))
				}
			}
			rows.Close()
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func ready(n *corev1.Node) bool {
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func parseShards(v string) ([]int, error) {
	if v == "all" {
		out := make([]int, spec.Shards)
		for i := range out {
			out[i] = i
		}
		return out, nil
	}
	var out []int
	for _, f := range strings.Split(v, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil || n < 0 || n >= spec.Shards {
			return nil, fmt.Errorf("bad shard %q", f)
		}
		out = append(out, n)
	}
	return out, nil
}

type tolerationFlag []corev1.Toleration

func (t *tolerationFlag) String() string { return fmt.Sprint(*t) }

func (t *tolerationFlag) Set(v string) error {
	kv, effect, ok := strings.Cut(v, ":")
	k, val, ok2 := strings.Cut(kv, "=")
	if !ok || !ok2 {
		return fmt.Errorf("toleration %q must be key=value:Effect", v)
	}
	*t = append(*t, corev1.Toleration{Key: k, Operator: corev1.TolerationOpEqual, Value: val, Effect: corev1.TaintEffect(effect)})
	return nil
}

func parseSelector(v string) map[string]string {
	if v == "" {
		return nil
	}
	m := map[string]string{}
	for _, kv := range strings.Split(v, ",") {
		if k, val, ok := strings.Cut(kv, "="); ok {
			m[k] = val
		}
	}
	return m
}

func kubeConfig(path string) (*rest.Config, error) {
	if path == "" {
		return rest.InClusterConfig()
	}
	return clientcmd.BuildConfigFromFlags("", path)
}

func hostname() string {
	h, _ := os.Hostname()
	return h
}

func fatal(what string, err error) {
	slog.Error(what, "err", err)
	os.Exit(1)
}
