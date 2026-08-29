// Package reconcile turns admitted jobs into Kubernetes workloads and turns
// what Kubernetes reports back into lifecycle moves. Each shard of tenants is
// reconciled by whichever replica holds that shard's lease, and every write it
// makes, in Postgres or in the cluster, carries the lease's fence.
package reconcile

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	appslisters "k8s.io/client-go/listers/apps/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/fault"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/fence"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lease"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/lifecycle"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/spec"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/telemetry"
)

type Config struct {
	Holder string
	// SystemNamespace holds the fence ConfigMaps.
	SystemNamespace string
	Interval        time.Duration
	// FenceSettle is how long a new holder waits after raising the shard's
	// fence before writing. The API server checks admission policies against
	// its own cached copy of the ConfigMap, so a write sent the instant after
	// the raise could be judged against the old value.
	FenceSettle time.Duration
	// StartTimeout fails an attempt whose workload never started, such as a
	// pod that stays unschedulable after the capacity it was admitted against
	// disappeared with a node.
	StartTimeout time.Duration
	Policy       lifecycle.Policy
	// Placement is added to every workload pod. It is empty in normal
	// operation; evidence runs use it to keep tenant work on its own node pool.
	Placement Placement
	// Fencing off skips raising the Kubernetes fence and writes objects with
	// fence 0, for the negative control. It cannot switch off the admission
	// policy, which must be uninstalled for that run.
	Fencing bool
}

type Placement struct {
	Tolerations  []corev1.Toleration
	NodeSelector map[string]string
}

type Reconciler struct {
	cfg     Config
	store   *store.Store
	kube    kubernetes.Interface
	pods    corelisters.PodLister
	deploys appslisters.DeploymentLister
	synced  []cache.InformerSynced

	mu    sync.Mutex
	wakes map[int]chan struct{}
}

// New builds informers over every object Atlas manages, in all namespaces.
// They are shared by every shard this replica holds.
func New(s *store.Store, kube kubernetes.Interface, cfg Config) (*Reconciler, informers.SharedInformerFactory) {
	f := informers.NewSharedInformerFactoryWithOptions(kube, 10*time.Minute,
		informers.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = fence.LabelManaged + "=true" }))
	r := &Reconciler{cfg: cfg, store: s, kube: kube, wakes: map[int]chan struct{}{}}
	pi := f.Core().V1().Pods()
	di := f.Apps().V1().Deployments()
	r.pods, r.deploys = pi.Lister(), di.Lister()
	r.synced = []cache.InformerSynced{pi.Informer().HasSynced, di.Informer().HasSynced}
	h := cache.ResourceEventHandlerFuncs{
		AddFunc:    r.wakeFor,
		UpdateFunc: func(_, o any) { r.wakeFor(o) },
		DeleteFunc: r.wakeFor,
	}
	pi.Informer().AddEventHandler(h)
	di.Informer().AddEventHandler(h)
	return r, f
}

// wakeFor runs the object's shard now instead of at its next tick, so a job
// finishing or starting is recorded without waiting out the interval.
func (r *Reconciler) wakeFor(o any) {
	if d, ok := o.(cache.DeletedFinalStateUnknown); ok {
		o = d.Obj
	}
	m, ok := o.(metav1.Object)
	if !ok {
		return
	}
	s, err := strconv.Atoi(m.GetLabels()[fence.LabelShard])
	if err != nil {
		return
	}
	r.mu.Lock()
	ch := r.wakes[s]
	r.mu.Unlock()
	if ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// Work returns the function leader.Run calls while shard's lease is held.
func (r *Reconciler) Work(shard int) func(context.Context, lease.Grant) {
	return func(ctx context.Context, g lease.Grant) {
		auth := store.Authority{Lease: g.Name, Fence: g.Fence, Holder: r.cfg.Holder}
		if !cache.WaitForCacheSync(ctx.Done(), r.synced...) {
			return
		}
		if r.cfg.Fencing {
			if err := fence.Raise(ctx, r.kube, r.cfg.SystemNamespace, shard, g.Fence); err != nil {
				slog.Warn("could not raise shard fence; giving the shard up", "shard", shard, "fence", g.Fence, "err", err)
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(r.cfg.FenceSettle):
			}
		}
		// Tenants can be added at any time, including before the tenant
		// records reach Postgres on a fresh install, so namespaces and quotas
		// are re-applied on a timer as well as when the lease is won.
		lastTenants := time.Time{}
		wake := make(chan struct{}, 1)
		r.mu.Lock()
		r.wakes[shard] = wake
		r.mu.Unlock()
		defer func() {
			r.mu.Lock()
			delete(r.wakes, shard)
			r.mu.Unlock()
		}()
		t := time.NewTicker(r.cfg.Interval)
		defer t.Stop()
		for ctx.Err() == nil {
			if time.Since(lastTenants) > tenantEvery {
				if err := r.ensureTenants(ctx, shard); err != nil {
					slog.Warn("tenant namespaces", "shard", shard, "err", err)
				} else {
					lastTenants = time.Now()
				}
			}
			if err := r.Sync(ctx, shard, auth); err != nil && ctx.Err() == nil {
				if errors.Is(err, errFenced) {
					slog.Warn("shard writes rejected by fence; stopping", "shard", shard, "fence", g.Fence)
					return
				}
				slog.Warn("shard sync failed", "shard", shard, "err", err)
			}
			select {
			case <-ctx.Done():
			case <-t.C:
			case <-wake:
			}
		}
	}
}

var errFenced = errors.New("fenced out")

const tenantEvery = 30 * time.Second

func (r *Reconciler) ensureTenants(ctx context.Context, shard int) error {
	ts, err := r.store.Tenants(ctx)
	if err != nil {
		return err
	}
	for _, t := range ts {
		if spec.ShardOf(t.ID) != shard {
			continue
		}
		if err := r.ensureTenant(ctx, t); err != nil {
			return err
		}
	}
	return nil
}

func (r *Reconciler) ensureTenant(ctx context.Context, t store.Tenant) error {
	ns, rq := tenantObjects(t)
	if _, err := r.kube.CoreV1().Namespaces().Create(ctx, ns, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	_, err := r.kube.CoreV1().ResourceQuotas(t.Namespace).Create(ctx, rq, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		_, err = r.kube.CoreV1().ResourceQuotas(t.Namespace).Update(ctx, rq, metav1.UpdateOptions{})
	}
	return err
}

// observed is what the cluster says about one attempt's workload.
type observed struct {
	exists  bool
	fence   int64
	started bool
	done    bool
	failed  string
}

func (r *Reconciler) observe(j store.Job) observed {
	name := ObjectName(j)
	var meta metav1.Object
	var o observed
	switch j.Spec.Kind {
	case spec.Training:
		p, err := r.pods.Pods(j.Namespace).Get(name)
		if err != nil {
			return o
		}
		meta = p
		switch p.Status.Phase {
		case corev1.PodSucceeded:
			o.done = true
		case corev1.PodFailed:
			o.failed = "pod failed: " + podFailure(p)
		}
		o.started = p.Status.Phase == corev1.PodRunning || p.Status.Phase == corev1.PodSucceeded
	case spec.Inference:
		d, err := r.deploys.Deployments(j.Namespace).Get(name)
		if err != nil {
			return o
		}
		meta = d
		want := int32(1)
		if d.Spec.Replicas != nil {
			want = *d.Spec.Replicas
		}
		o.started = d.Status.ObservedGeneration >= d.Generation && d.Status.AvailableReplicas >= want
		for _, c := range d.Status.Conditions {
			if c.Type == appsv1.DeploymentProgressing && c.Status == corev1.ConditionFalse && c.Reason == "ProgressDeadlineExceeded" {
				o.failed = "deployment never became available"
			}
		}
	}
	o.exists = true
	o.fence, _ = strconv.ParseInt(meta.GetAnnotations()[fence.AnnFence], 10, 64)
	return o
}

// podFailure names why a pod failed: eviction and similar reasons are on the
// pod, a non-zero exit is on its container.
func podFailure(p *corev1.Pod) string {
	if p.Status.Reason != "" {
		return p.Status.Reason
	}
	for _, c := range p.Status.ContainerStatuses {
		if t := c.State.Terminated; t != nil {
			return fmt.Sprintf("%s, exit code %d", t.Reason, t.ExitCode)
		}
	}
	return "unknown"
}

// Sync runs one pass over the shard: create what admission promised, record
// what the cluster reports, and remove workloads nobody owns any more.
func (r *Reconciler) Sync(ctx context.Context, shard int, auth store.Authority) error {
	live, err := r.store.Jobs(ctx, `s.shard = $1 AND s.state IN ('ADMITTED', 'RUNNING')`, shard)
	if err != nil {
		return err
	}
	wantFence := int64(0)
	if r.cfg.Fencing {
		wantFence = auth.Fence
	}
	liveNames := map[string]bool{}
	for _, j := range live {
		liveNames[j.Namespace+"/"+ObjectName(j)] = true
		o := r.observe(j)
		var err error
		acted := true
		switch {
		case !o.exists && j.State == lifecycle.Admitted:
			err = r.create(ctx, j, auth, wantFence)
		case !o.exists && j.State == lifecycle.Running:
			err = r.move(ctx, auth, j, lifecycle.AttemptFailed, "workload object disappeared")
		// Stamp before acting on what the object reports, so an outcome is
		// only recorded by the holder whose claim the object carries.
		case o.fence < wantFence:
			err = r.adopt(ctx, j, auth)
		case o.failed != "":
			err = r.move(ctx, auth, j, lifecycle.AttemptFailed, o.failed)
		case o.done:
			err = r.move(ctx, auth, j, lifecycle.Succeed, "")
		case o.started && j.State == lifecycle.Admitted:
			err = r.move(ctx, auth, j, lifecycle.Start, "")
		case j.State == lifecycle.Admitted && j.AdmittedAt != nil && time.Since(*j.AdmittedAt) > r.cfg.StartTimeout:
			err = r.move(ctx, auth, j, lifecycle.AttemptFailed, "did not start within the start timeout")
		default:
			acted = false
		}
		// A refusal is only reported as errFenced after the lease row itself
		// showed a newer fence, so one is proof enough to stop.
		if errors.Is(err, errFenced) {
			return errFenced
		}
		switch {
		case err != nil && !errors.Is(err, store.ErrStale):
			telemetry.ReconcileOps.WithLabelValues("error").Inc()
			slog.Warn("reconcile", "job", j.ID, "err", err)
		case acted:
			telemetry.ReconcileOps.WithLabelValues("ok").Inc()
		}
	}
	return r.collect(ctx, shard, liveNames)
}

func (r *Reconciler) move(ctx context.Context, auth store.Authority, j store.Job, ev lifecycle.Event, reason string) error {
	defer func(start time.Time) { telemetry.Write.Observe(time.Since(start).Seconds()) }(time.Now())
	if err := fault.BeforeWrite(ctx); err != nil {
		return err
	}
	d, err := r.store.Apply(ctx, r.cfg.Policy, auth, store.Move{
		JobID: j.ID, From: j.State, Attempt: j.Attempt, Event: ev, Reason: reason, Jitter: rand.Float64(),
	}, j.MaxAttempts)
	if err == nil {
		telemetry.Transitions.WithLabelValues(string(d.To)).Inc()
		return nil
	}
	if errors.Is(err, store.ErrStale) && r.fenceMoved(ctx, auth) {
		telemetry.FenceRejects.WithLabelValues("postgres").Inc()
		return errFenced
	}
	return err
}

// fenceMoved tells a refused move caused by a newer lease holder from one
// caused by the job moving on, such as a tenant cancelling it mid-pass.
func (r *Reconciler) fenceMoved(ctx context.Context, auth store.Authority) bool {
	var cur int64
	if err := r.store.Pool.QueryRow(ctx, `SELECT fence FROM leases WHERE name = $1`, auth.Lease).Scan(&cur); err != nil {
		return false
	}
	return cur != auth.Fence
}

func (r *Reconciler) create(ctx context.Context, j store.Job, auth store.Authority, f int64) error {
	defer func(start time.Time) { telemetry.Write.Observe(time.Since(start).Seconds()) }(time.Now())
	if err := fault.BeforeWrite(ctx); err != nil {
		return err
	}
	name := ObjectName(j)
	if err := r.store.ClaimObject(ctx, auth, j.ID, j.Attempt, name); err != nil {
		if errors.Is(err, store.ErrStale) && r.fenceMoved(ctx, auth) {
			telemetry.FenceRejects.WithLabelValues("postgres").Inc()
			return errFenced
		}
		return err
	}
	fault.AfterClaim(ctx)
	wctx := fault.WriteContext(ctx)
	var err error
	switch j.Spec.Kind {
	case spec.Training:
		_, err = r.kube.CoreV1().Pods(j.Namespace).Create(wctx, trainingPod(j, f, r.cfg.Placement), metav1.CreateOptions{})
	case spec.Inference:
		d, svc := inference(j, f, r.cfg.Placement)
		_, err = r.kube.AppsV1().Deployments(j.Namespace).Create(wctx, d, metav1.CreateOptions{})
		if err == nil || apierrors.IsAlreadyExists(err) {
			if _, serr := r.kube.CoreV1().Services(j.Namespace).Create(wctx, svc, metav1.CreateOptions{}); serr != nil && !apierrors.IsAlreadyExists(serr) {
				err = serr
			}
		}
	}
	switch {
	case err == nil:
		if j.AdmittedAt != nil {
			telemetry.Reconcile.WithLabelValues(strconv.Itoa(j.Shard)).Observe(time.Since(*j.AdmittedAt).Seconds())
		}
		return nil
	case apierrors.IsAlreadyExists(err):
		// A previous pass, or a previous holder, created it; the cache had
		// not caught up. Adoption raises its fence if it is ours to raise.
		return r.adopt(ctx, j, auth)
	case apierrors.IsNotFound(err):
		// The tenant's namespace does not exist yet. Create it now; the
		// workload follows on the next pass.
		return r.ensureTenant(ctx, store.Tenant{ID: j.TenantID, Namespace: j.Namespace, GPUQuota: r.quotaOf(ctx, j.TenantID)})
	case apierrors.IsForbidden(err) || apierrors.IsInvalid(err):
		if isFenceDenial(err) {
			telemetry.FenceRejects.WithLabelValues("kubernetes").Inc()
			return errFenced
		}
		if isTransient(err) {
			return err
		}
		// Validation or policy: this attempt can never be created as is.
		return r.move(ctx, auth, j, lifecycle.AttemptFailed, "create refused: "+err.Error())
	}
	return err
}

func (r *Reconciler) quotaOf(ctx context.Context, tenant string) int {
	var q int
	r.store.Pool.QueryRow(ctx, `SELECT gpu_quota FROM tenants WHERE id = $1`, tenant).Scan(&q)
	return q
}

func isFenceDenial(err error) bool {
	var st apierrors.APIStatus
	if !errors.As(err, &st) {
		return false
	}
	return strings.Contains(st.Status().Message, "stale fence")
}

// isTransient reports a refusal that clears by itself: quota still held by a
// previous attempt's pod that is shutting down, or a namespace so new that
// its default service account does not exist yet. The next pass retries, and
// the start timeout bounds how long that can go on.
func isTransient(err error) bool {
	var st apierrors.APIStatus
	if !errors.As(err, &st) {
		return false
	}
	m := st.Status().Message
	return strings.Contains(m, "exceeded quota") || strings.Contains(m, "service account")
}

// adopt rewrites an existing object's fence annotation to this holder's
// fence, after recording the claim in Postgres. The annotation patch is an
// update, which the admission policy checks like any other write.
func (r *Reconciler) adopt(ctx context.Context, j store.Job, auth store.Authority) error {
	if !r.cfg.Fencing {
		return nil
	}
	name := ObjectName(j)
	if err := r.store.ClaimObject(ctx, auth, j.ID, j.Attempt, name); err != nil {
		if errors.Is(err, store.ErrStale) && r.fenceMoved(ctx, auth) {
			return errFenced
		}
		return err
	}
	fault.AfterClaim(ctx)
	ctx = fault.WriteContext(ctx)
	patch := []byte(`{"metadata":{"annotations":{"` + fence.AnnFence + `":"` + strconv.FormatInt(auth.Fence, 10) + `"}}}`)
	var err error
	switch j.Spec.Kind {
	case spec.Training:
		_, err = r.kube.CoreV1().Pods(j.Namespace).Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
	case spec.Inference:
		_, err = r.kube.AppsV1().Deployments(j.Namespace).Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
		if err == nil {
			_, err = r.kube.CoreV1().Services(j.Namespace).Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
		}
	}
	if err != nil && isFenceDenial(err) {
		telemetry.FenceRejects.WithLabelValues("kubernetes").Inc()
		return errFenced
	}
	return err
}

// collect deletes workloads in the shard that no live attempt owns: those of
// finished jobs, and those of attempts a retry superseded. Finished training
// pods go too, once their outcome is in the ledger; left alone, thousands of
// them would sit in the scheduler's and kubelets' working set until the
// cluster's own garbage collection got to them. Objects that match no job at all are left alone and counted: deleting
// something this controller cannot account for is not its call.
func (r *Reconciler) collect(ctx context.Context, shard int, live map[string]bool) error {
	sel := labels.SelectorFromSet(labels.Set{fence.LabelShard: strconv.Itoa(shard)})
	pods, _ := r.pods.List(sel)
	deps, _ := r.deploys.List(sel)
	type obj struct {
		ns, name, jobID string
		training        bool
	}
	var stray []obj
	for _, p := range pods {
		if !live[p.Namespace+"/"+p.Name] && p.DeletionTimestamp == nil {
			stray = append(stray, obj{p.Namespace, p.Name, p.Labels[fence.LabelJob], true})
		}
	}
	for _, d := range deps {
		if !live[d.Namespace+"/"+d.Name] && d.DeletionTimestamp == nil {
			stray = append(stray, obj{d.Namespace, d.Name, d.Labels[fence.LabelJob], false})
		}
	}
	if len(stray) == 0 {
		return nil
	}
	ids := make([]string, 0, len(stray))
	for _, o := range stray {
		ids = append(ids, o.jobID)
	}
	owners, err := r.store.Jobs(ctx, `s.id = ANY($1)`, ids)
	if err != nil {
		return err
	}
	byID := map[string]store.Job{}
	for _, j := range owners {
		byID[j.ID] = j
	}
	bg := metav1.DeletePropagationBackground
	for _, o := range stray {
		if _, ok := byID[o.jobID]; !ok {
			continue
		}
		// Live jobs reach here only when the object belongs to an older
		// attempt; every terminal job's objects go.
		opts := metav1.DeleteOptions{PropagationPolicy: &bg}
		var err error
		if o.training {
			err = r.kube.CoreV1().Pods(o.ns).Delete(ctx, o.name, opts)
		} else {
			err = r.kube.AppsV1().Deployments(o.ns).Delete(ctx, o.name, opts)
			if err == nil || apierrors.IsNotFound(err) {
				err = r.kube.CoreV1().Services(o.ns).Delete(ctx, o.name, opts)
			}
		}
		if err != nil && !apierrors.IsNotFound(err) {
			slog.Warn("delete stray workload", "object", o.ns+"/"+o.name, "err", err)
		}
	}
	return nil
}
