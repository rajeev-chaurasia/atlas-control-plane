package audit

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

// Event is one version of one Atlas-written object, or of one shard's fence
// ConfigMap (kind "Fence"), as the API server reported it to a watch. Type
// "gap" marks a watch that had to start over from a fresh listing, during
// which an object created and deleted again could have gone unseen. RV is the
// version's resourceVersion, which kube-apiserver takes from etcd's single
// revision counter, so it orders versions of different objects too.
type Event struct {
	At       time.Time `json:"at"`
	Type     string    `json:"type"`
	Kind     string    `json:"kind,omitempty"`
	UID      string    `json:"uid,omitempty"`
	NS       string    `json:"ns,omitempty"`
	Name     string    `json:"name,omitempty"`
	Job      string    `json:"job,omitempty"`
	Tenant   string    `json:"tenant,omitempty"`
	Shard    string    `json:"shard,omitempty"`
	RV       uint64    `json:"rv,omitempty"`
	Attempt  int       `json:"attempt,omitempty"`
	Fence    int64     `json:"fence,omitempty"`
	Finished bool      `json:"finished,omitempty"`
	Deleting bool      `json:"deleting,omitempty"`
	Detail   string    `json:"detail,omitempty"`
}

// Record writes every version of every object Atlas writes, from now until
// ctx ends. Atlas deletes a training pod once its outcome is in the ledger,
// so a listing taken after a run would miss most of what was written; the
// audit judges this recording instead. It returns once the initial listing
// has been written, and keeps recording in the background; the returned
// function stops it and flushes.
func Record(ctx context.Context, kube kubernetes.Interface, w io.Writer) (stop func() error, err error) {
	ctx, cancel := context.WithCancel(ctx)
	bw := bufio.NewWriter(w)
	enc := json.NewEncoder(bw)
	var mu sync.Mutex
	var werr error
	emit := func(e Event) {
		mu.Lock()
		defer mu.Unlock()
		if werr == nil {
			werr = enc.Encode(e)
		}
	}
	f := informers.NewSharedInformerFactoryWithOptions(kube, 0,
		informers.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = "atlas.dev/managed=true" }))
	add := func(kind string, inf cache.SharedIndexInformer) error {
		if err := inf.SetWatchErrorHandler(func(_ *cache.Reflector, err error) {
			if apierrors.IsResourceExpired(err) || apierrors.IsGone(err) {
				emit(Event{At: time.Now().UTC(), Type: "gap", Kind: kind, Detail: err.Error()})
			}
		}); err != nil {
			return err
		}
		on := func(typ string) func(any) {
			return func(o any) {
				if d, ok := o.(cache.DeletedFinalStateUnknown); ok {
					o = d.Obj
				}
				if e, ok := toEvent(kind, o); ok {
					e.At, e.Type = time.Now().UTC(), typ
					emit(e)
				}
			}
		}
		_, err := inf.AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc:    on("add"),
			UpdateFunc: func(_, o any) { on("update")(o) },
			DeleteFunc: on("delete"),
		})
		return err
	}
	for kind, inf := range map[string]cache.SharedIndexInformer{
		"Pod":        f.Core().V1().Pods().Informer(),
		"Deployment": f.Apps().V1().Deployments().Informer(),
		"Service":    f.Core().V1().Services().Informer(),
		"Fence":      f.Core().V1().ConfigMaps().Informer(),
	} {
		if err := add(kind, inf); err != nil {
			cancel()
			return nil, err
		}
	}
	f.Start(ctx.Done())
	for typ, ok := range f.WaitForCacheSync(ctx.Done()) {
		if !ok {
			cancel()
			return nil, fmt.Errorf("recording: %v never listed", typ)
		}
	}
	return func() error {
		cancel()
		f.Shutdown()
		mu.Lock()
		defer mu.Unlock()
		if werr != nil {
			return werr
		}
		return bw.Flush()
	}, nil
}

// toEvent keeps only objects Atlas itself writes. A Deployment's pods carry
// Atlas's labels too, but the ReplicaSet controller writes them, so they are
// left out, as they are from the listing.
func toEvent(kind string, o any) (Event, bool) {
	var m metav1.ObjectMeta
	finished := false
	switch v := o.(type) {
	case *corev1.Pod:
		if len(v.OwnerReferences) > 0 {
			return Event{}, false
		}
		m = v.ObjectMeta
		finished = v.Status.Phase == corev1.PodSucceeded || v.Status.Phase == corev1.PodFailed
	case *appsv1.Deployment:
		m = v.ObjectMeta
	case *corev1.Service:
		m = v.ObjectMeta
	case *corev1.ConfigMap:
		shard, ok := strings.CutPrefix(v.Name, "atlas-fence-")
		if !ok {
			return Event{}, false
		}
		f, _ := strconv.ParseInt(v.Data["fence"], 10, 64)
		rv, _ := strconv.ParseUint(v.ResourceVersion, 10, 64)
		return Event{Kind: kind, UID: string(v.UID), NS: v.Namespace, Name: v.Name, Shard: shard, Fence: f, RV: rv}, true
	default:
		return Event{}, false
	}
	a, _ := strconv.Atoi(m.Labels["atlas.dev/attempt"])
	f, _ := strconv.ParseInt(m.Annotations["atlas.dev/fence"], 10, 64)
	rv, _ := strconv.ParseUint(m.ResourceVersion, 10, 64)
	return Event{Kind: kind, UID: string(m.UID), NS: m.Namespace, Name: m.Name, Job: m.Labels["atlas.dev/job"],
		Tenant: m.Labels["atlas.dev/tenant"], Shard: m.Labels["atlas.dev/shard"], Attempt: a, Fence: f, RV: rv,
		Finished: finished, Deleting: m.DeletionTimestamp != nil}, true
}
