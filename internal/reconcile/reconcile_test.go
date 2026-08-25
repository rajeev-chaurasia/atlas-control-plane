package reconcile

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/fence"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lease"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lifecycle"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/spec"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/testdb"
)

var (
	admin      kubernetes.Interface
	controller kubernetes.Interface
)

// TestMain starts a real kube-apiserver and etcd. There is no controller
// manager or kubelet, so nothing creates default service accounts or runs
// pods; tests write pod status themselves where they need the cluster to
// report progress.
func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		if os.Getenv("ATLAS_REQUIRE_KUBE") != "" {
			fmt.Fprintln(os.Stderr, "KUBEBUILDER_ASSETS is required")
			os.Exit(1)
		}
		fmt.Fprintln(os.Stderr, "skipping reconcile tests: KUBEBUILDER_ASSETS unset")
		os.Exit(0)
	}
	env := &envtest.Environment{}
	// Without a controller manager no namespace ever gets its default
	// service account, which this admission plugin would wait for.
	env.ControlPlane.GetAPIServer().Configure().Append("disable-admission-plugins", "ServiceAccount")
	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	admin = kubernetes.NewForConfigOrDie(cfg)
	// The controller is identified to the admission policies by its service
	// account name, so tests act as that account.
	imp := rest.CopyConfig(cfg)
	imp.Impersonate = rest.ImpersonationConfig{UserName: fence.Username(fence.SystemNS), Groups: []string{"system:masters"}}
	controller = kubernetes.NewForConfigOrDie(imp)

	ctx := context.Background()
	admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: fence.SystemNS}}, metav1.CreateOptions{})
	for name, v := range map[string]int32{"atlas-high": 1000, "atlas-normal": 500, "atlas-low": 100} {
		admin.SchedulingV1().PriorityClasses().Create(ctx, &schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: name}, Value: v}, metav1.CreateOptions{})
	}
	if err := fence.Install(ctx, admin, fence.SystemNS); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := waitForPolicies(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	env.Stop()
	os.Exit(code)
}

// waitForPolicies probes until the API server enforces the ownership policy,
// which it does only after its policy informer has compiled it.
func waitForPolicies(ctx context.Context) error {
	admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "probe"}}, metav1.CreateOptions{})
	for i := 0; i < 300; i++ {
		cm := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("probe-%d", i), Namespace: "probe"},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 80}}},
		}
		_, err := controller.CoreV1().Services("probe").Create(ctx, cm, metav1.CreateOptions{})
		if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("admission policies never took effect")
}

type rig struct {
	t     *testing.T
	ctx   context.Context
	store *store.Store
	shard int
	tid   string
}

var tenantSeq int

// newRig gives each test its own tenant, so tests share the API server
// without seeing each other's objects.
func newRig(t *testing.T) *rig {
	t.Helper()
	tenantSeq++
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	s := &store.Store{Pool: testdb.Open(t, "reconcile")}
	tid := fmt.Sprintf("r%d%d", time.Now().UnixNano()%100000, tenantSeq)
	if err := s.UpsertTenant(ctx, store.Tenant{ID: tid, Namespace: fence.TenantPrefix + tid, Weight: 1, MaxConcurrent: 10, GPUQuota: 4, MaxQueued: 10, TokenSHA256: tid}); err != nil {
		t.Fatal(err)
	}
	shard := spec.ShardOf(tid)
	// The database is reset per test but the cluster is not, so the lease
	// starts from the fence the cluster already recorded for this shard.
	var recorded int64
	if cm, err := admin.CoreV1().ConfigMaps(fence.SystemNS).Get(ctx, fence.ConfigMapName(shard), metav1.GetOptions{}); err == nil {
		recorded, _ = strconv.ParseInt(cm.Data["fence"], 10, 64)
	}
	if _, err := s.Pool.Exec(ctx, `INSERT INTO leases (name, fence) VALUES ($1, $2)`, fmt.Sprintf("shard-%d", shard), recorded); err != nil {
		t.Fatal(err)
	}
	return &rig{t: t, ctx: ctx, store: s, shard: shard, tid: tid}
}

func (r *rig) reconciler(holder string) *Reconciler {
	rec, f := New(r.store, controller, Config{
		Holder: holder, SystemNamespace: fence.SystemNS, Interval: time.Hour, FenceSettle: 300 * time.Millisecond,
		StartTimeout: time.Hour, Policy: lifecycle.DefaultPolicy, Fencing: true,
	})
	f.Start(r.ctx.Done())
	f.WaitForCacheSync(r.ctx.Done())
	return rec
}

// take acquires the shard lease, raises the cluster fence, and returns the
// authority to act under, as Work does before its loop.
func (r *rig) take(holder string, ttl time.Duration) store.Authority {
	r.t.Helper()
	name := fmt.Sprintf("shard-%d", r.shard)
	g, ok, err := lease.Acquire(r.ctx, r.store.Pool, name, holder, ttl)
	if err != nil || !ok {
		r.t.Fatalf("acquire %s: %v %v", name, ok, err)
	}
	if err := fence.Raise(r.ctx, controller, fence.SystemNS, r.shard, g.Fence); err != nil {
		r.t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	return store.Authority{Lease: name, Fence: g.Fence, Holder: holder}
}

func (r *rig) admitted(key string) store.Job {
	r.t.Helper()
	sp := spec.Spec{Kind: spec.Training, Name: "mnist", IdempotencyKey: key, GPUs: 1, Image: "img:1"}
	sp.Normalize()
	j, _, err := r.store.Submit(r.ctx, r.tid, sp)
	if err != nil {
		r.t.Fatal(err)
	}
	g, ok, err := lease.Acquire(r.ctx, r.store.Pool, "admission", "adm", time.Minute)
	if !ok {
		var cur lease.Grant
		r.store.Pool.QueryRow(r.ctx, `SELECT fence FROM leases WHERE name = 'admission'`).Scan(&cur.Fence)
		g = lease.Grant{Name: "admission", Fence: cur.Fence}
	} else if err != nil {
		r.t.Fatal(err)
	}
	if _, err := r.store.Apply(r.ctx, lifecycle.DefaultPolicy, store.Authority{Lease: "admission", Fence: g.Fence, Holder: "adm"},
		store.Move{JobID: j.ID, From: lifecycle.Queued, Attempt: 1, Event: lifecycle.Admit}, j.MaxAttempts); err != nil {
		r.t.Fatal(err)
	}
	j, _ = r.store.Job(r.ctx, j.ID)
	return j
}

func (r *rig) eventually(what string, cond func() bool) {
	r.t.Helper()
	for i := 0; i < 100; i++ {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	r.t.Fatalf("never: %s", what)
}

func (r *rig) state(id string) lifecycle.State {
	j, _ := r.store.Job(r.ctx, id)
	return j.State
}

func TestAdmittedJobBecomesAFencedWorkloadAndFollowsItsStatus(t *testing.T) {
	r := newRig(t)
	rec := r.reconciler("a")
	auth := r.take("a", time.Minute)
	if err := rec.ensureTenants(r.ctx, r.shard); err != nil {
		t.Fatal(err)
	}
	j := r.admitted("k1")
	if err := rec.Sync(r.ctx, r.shard, auth); err != nil {
		t.Fatal(err)
	}
	name := ObjectName(j)
	k, err := admin.CoreV1().Pods(j.Namespace).Get(r.ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if k.Annotations[fence.AnnFence] != strconv.FormatInt(auth.Fence, 10) || k.Labels[fence.LabelTenant] != r.tid {
		t.Fatalf("object metadata: %+v", k.ObjectMeta)
	}
	if got := k.Spec.Containers[0].Resources.Limits[GPUResource]; got.Value() != 1 {
		t.Fatalf("gpu limit %v", got)
	}

	r.setPhase(j, corev1.PodRunning)
	r.eventually("job observed running", func() bool {
		rec.Sync(r.ctx, r.shard, auth)
		return r.state(j.ID) == lifecycle.Running
	})
	r.setPhase(j, corev1.PodSucceeded)
	r.eventually("job observed succeeded", func() bool {
		rec.Sync(r.ctx, r.shard, auth)
		return r.state(j.ID) == lifecycle.Succeeded
	})
	// Once the outcome is recorded the pod is removed, so finished work does
	// not pile up in the cluster.
	r.eventually("finished pod deleted", func() bool {
		rec.Sync(r.ctx, r.shard, auth)
		_, err := admin.CoreV1().Pods(j.Namespace).Get(r.ctx, name, metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	})
}

// setPhase stands in for the kubelet, which envtest does not run.
func (r *rig) setPhase(j store.Job, phase corev1.PodPhase) {
	r.t.Helper()
	p, err := admin.CoreV1().Pods(j.Namespace).Get(r.ctx, ObjectName(j), metav1.GetOptions{})
	if err != nil {
		r.t.Fatal(err)
	}
	p.Status.Phase = phase
	if phase == corev1.PodFailed {
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"}}}}
	}
	if _, err := admin.CoreV1().Pods(j.Namespace).UpdateStatus(r.ctx, p, metav1.UpdateOptions{}); err != nil {
		r.t.Fatal(err)
	}
}

// The point of the cluster-side fence: a controller that lost its shard but
// has not noticed cannot write, even if it gets past Postgres.
func TestAPIServerRefusesAStaleFence(t *testing.T) {
	r := newRig(t)
	rec := r.reconciler("a")
	old := r.take("a", 50*time.Millisecond)
	rec.ensureTenants(r.ctx, r.shard)
	j := r.admitted("k1")
	time.Sleep(100 * time.Millisecond)
	cur := r.take("b", time.Minute)
	if cur.Fence <= old.Fence {
		t.Fatalf("fence did not rise: %d then %d", old.Fence, cur.Fence)
	}

	_, err := controller.CoreV1().Pods(j.Namespace).Create(r.ctx, trainingPod(j, old.Fence, Placement{}), metav1.CreateOptions{})
	if err == nil || !isFenceDenial(err) {
		t.Fatalf("stale write was not refused by the API server: %v", err)
	}
	// And through the reconciler, the stale holder stops at Postgres first.
	if err := rec.Sync(r.ctx, r.shard, old); err != errFenced {
		t.Fatalf("stale sync: %v", err)
	}
	if _, err := admin.CoreV1().Pods(j.Namespace).Get(r.ctx, ObjectName(j), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("a stale holder's object exists: %v", err)
	}
	// The current holder writes fine.
	if err := rec.Sync(r.ctx, r.shard, cur); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.CoreV1().Pods(j.Namespace).Get(r.ctx, ObjectName(j), metav1.GetOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestNewHolderAdoptsTheOldHoldersObject(t *testing.T) {
	r := newRig(t)
	rec := r.reconciler("a")
	old := r.take("a", 50*time.Millisecond)
	rec.ensureTenants(r.ctx, r.shard)
	j := r.admitted("k1")
	if err := rec.Sync(r.ctx, r.shard, old); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	cur := r.take("b", time.Minute)
	r.eventually("object adopted under the new fence", func() bool {
		rec.Sync(r.ctx, r.shard, cur)
		k, err := admin.CoreV1().Pods(j.Namespace).Get(r.ctx, ObjectName(j), metav1.GetOptions{})
		return err == nil && k.Annotations[fence.AnnFence] == strconv.FormatInt(cur.Fence, 10)
	})
	var n int
	r.store.Pool.QueryRow(r.ctx, `SELECT count(*) FROM attempts WHERE spec_id = $1 AND fence = $2 AND holder = 'b'`, j.ID, cur.Fence).Scan(&n)
	if n != 1 {
		t.Fatal("the adoption was not recorded in the attempts table")
	}
}

// A holder that takes over records an outcome only for an object it has
// stamped with its own fence. Otherwise a claim whose stamp never landed (its
// claimer paused in between) is left newer than the object it names.
func TestNewHolderStampsAFinishedObjectBeforeRecordingItsOutcome(t *testing.T) {
	r := newRig(t)
	rec := r.reconciler("a")
	old := r.take("a", 50*time.Millisecond)
	rec.ensureTenants(r.ctx, r.shard)
	j := r.admitted("k1")
	if err := rec.Sync(r.ctx, r.shard, old); err != nil {
		t.Fatal(err)
	}
	r.setPhase(j, corev1.PodRunning)
	r.eventually("job observed running", func() bool {
		rec.Sync(r.ctx, r.shard, old)
		return r.state(j.ID) == lifecycle.Running
	})
	r.setPhase(j, corev1.PodSucceeded)
	time.Sleep(100 * time.Millisecond)
	cur := r.take("b", time.Minute)
	r.eventually("job observed succeeded", func() bool {
		rec.Sync(r.ctx, r.shard, cur)
		return r.state(j.ID) == lifecycle.Succeeded
	})
	k, err := admin.CoreV1().Pods(j.Namespace).Get(r.ctx, ObjectName(j), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if k.Annotations[fence.AnnFence] != strconv.FormatInt(cur.Fence, 10) {
		t.Fatalf("outcome recorded for an object stamped %s, holder fence %d", k.Annotations[fence.AnnFence], cur.Fence)
	}
}

func TestFailedAttemptIsRetriedAndItsObjectRemoved(t *testing.T) {
	r := newRig(t)
	rec := r.reconciler("a")
	auth := r.take("a", time.Minute)
	rec.ensureTenants(r.ctx, r.shard)
	j := r.admitted("k1")
	rec.Sync(r.ctx, r.shard, auth)
	r.setPhase(j, corev1.PodFailed)
	r.eventually("attempt requeued", func() bool {
		rec.Sync(r.ctx, r.shard, auth)
		got, _ := r.store.Job(r.ctx, j.ID)
		return got.State == lifecycle.Queued && got.Attempt == 2
	})
	r.eventually("old attempt's object deleted", func() bool {
		rec.Sync(r.ctx, r.shard, auth)
		_, err := admin.CoreV1().Pods(j.Namespace).Get(r.ctx, ObjectName(j), metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	})
}

func TestOwnershipPolicies(t *testing.T) {
	r := newRig(t)
	rec := r.reconciler("a")
	auth := r.take("a", time.Minute)
	rec.ensureTenants(r.ctx, r.shard)
	j := r.admitted("k1")

	wrongNS := trainingPod(j, auth.Fence, Placement{})
	wrongNS.Namespace = fence.SystemNS
	if _, err := controller.CoreV1().Pods(fence.SystemNS).Create(r.ctx, wrongNS, metav1.CreateOptions{}); err == nil {
		t.Error("controller wrote a tenant workload outside the tenant's namespace")
	}
	noShard := trainingPod(j, auth.Fence, Placement{})
	delete(noShard.Labels, fence.LabelShard)
	if _, err := controller.CoreV1().Pods(j.Namespace).Create(r.ctx, noShard, metav1.CreateOptions{}); err == nil {
		t.Error("controller wrote an object with no shard label, which no fence binding would check")
	}

	cm, err := admin.CoreV1().ConfigMaps(fence.SystemNS).Get(r.ctx, fence.ConfigMapName(r.shard), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cm.Data["fence"] = "0"
	if _, err := admin.CoreV1().ConfigMaps(fence.SystemNS).Update(r.ctx, cm, metav1.UpdateOptions{}); err == nil || !strings.Contains(err.Error(), "only rise") {
		t.Errorf("fence lowered: %v", err)
	}
	if err := admin.CoreV1().ConfigMaps(fence.SystemNS).Delete(r.ctx, fence.ConfigMapName(r.shard), metav1.DeleteOptions{}); err == nil {
		t.Error("fence ConfigMap deleted")
	}
}

// A shard won before its tenants were recorded must still create their
// namespaces: on a fresh install the tenant records can arrive after the
// controller has already taken every shard.
func TestTenantAddedAfterTheShardWasWonStillGetsItsNamespace(t *testing.T) {
	r := newRig(t)
	rec := r.reconciler("a")
	auth := r.take("a", time.Minute)
	j := r.admitted("k1")
	r.eventually("namespace created and workload written without a new lease", func() bool {
		rec.Sync(r.ctx, r.shard, auth)
		_, err := admin.CoreV1().Pods(j.Namespace).Get(r.ctx, ObjectName(j), metav1.GetOptions{})
		return err == nil
	})
}

// A pod refused for quota still held by a terminating pod, or for a service
// account the namespace has not got yet, must be retried rather than burn an
// attempt; a policy refusal must not be retried.
func TestOnlyTransientRefusalsAreRetried(t *testing.T) {
	gr := corev1.Resource("pods")
	cases := map[string]bool{
		`exceeded quota: atlas-gpu, requested: requests.nvidia.com/gpu=1, used: requests.nvidia.com/gpu=4, limited: requests.nvidia.com/gpu=4`: true,
		`error looking up service account tenant-t1/default: serviceaccount "default" not found`:                                               true,
		`ValidatingAdmissionPolicy 'atlas-ownership' denied request: atlas objects must live in their tenant's namespace`:                      false,
	}
	for msg, want := range cases {
		if got := isTransient(apierrors.NewForbidden(gr, "p", errors.New(msg))); got != want {
			t.Errorf("%q: transient %v, want %v", msg, got, want)
		}
	}
}
