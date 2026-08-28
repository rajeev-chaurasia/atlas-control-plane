// Package release drives a canary through the Argo CD Application that
// deploys Atlas. Releases are expressed as Helm parameters on the
// Application, so Argo CD remains the only thing that changes the cluster,
// and the Application itself records what was released and decided.
package release

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

var appGVR = schema.GroupVersionResource{Group: "argoproj.io", Version: "v1alpha1", Resource: "applications"}

const (
	AnnStarted  = "atlas.dev/canary-started"
	AnnRelease  = "atlas.dev/release-id"
	AnnPrevious = "atlas.dev/previous-tag"
	AnnDecision = "atlas.dev/last-decision"
)

type App struct {
	client    dynamic.Interface
	Namespace string
	Name      string
}

func New(c dynamic.Interface, ns, name string) *App {
	return &App{client: c, Namespace: ns, Name: name}
}

type State struct {
	StableTag string
	Canary    bool
	CanaryTag string
	Started   time.Time
	ReleaseID string
	Decision  string
	Params    map[string]string
}

func (a *App) get(ctx context.Context) (*unstructured.Unstructured, error) {
	return a.client.Resource(appGVR).Namespace(a.Namespace).Get(ctx, a.Name, metav1.GetOptions{})
}

func (a *App) State(ctx context.Context) (State, error) {
	u, err := a.get(ctx)
	if err != nil {
		return State{}, err
	}
	params := map[string]string{}
	list, _, _ := unstructured.NestedSlice(u.Object, "spec", "source", "helm", "parameters")
	for _, p := range list {
		m, _ := p.(map[string]any)
		n, _ := m["name"].(string)
		v, _ := m["value"].(string)
		params[n] = v
	}
	ann := u.GetAnnotations()
	st := State{
		StableTag: params["image.tag"], Canary: params["canary.enabled"] == "true", CanaryTag: params["canary.tag"],
		ReleaseID: ann[AnnRelease], Decision: ann[AnnDecision], Params: params,
	}
	st.Started, _ = time.Parse(time.RFC3339, ann[AnnStarted])
	return st, nil
}

// patch replaces the helm parameter list with params and merges annotations,
// in one merge patch so Argo CD never syncs half a decision.
func (a *App) patch(ctx context.Context, params map[string]string, ann map[string]string) error {
	var list []map[string]string
	for _, k := range sortedKeys(params) {
		list = append(list, map[string]string{"name": k, "value": params[k]})
	}
	body, _ := json.Marshal(map[string]any{
		"metadata": map[string]any{"annotations": ann},
		"spec":     map[string]any{"source": map[string]any{"helm": map[string]any{"parameters": list}}},
	})
	_, err := a.client.Resource(appGVR).Namespace(a.Namespace).Patch(ctx, a.Name, types.MergePatchType, body, metav1.PatchOptions{})
	return err
}

// Start begins a canary of tag. It refuses while another canary is running.
func (a *App) Start(ctx context.Context, tag, id string) error {
	st, err := a.State(ctx)
	if err != nil {
		return err
	}
	if st.Canary {
		return fmt.Errorf("release %s is still in canary", st.ReleaseID)
	}
	p := st.Params
	p["canary.enabled"], p["canary.tag"] = "true", tag
	return a.patch(ctx, p, map[string]string{AnnStarted: time.Now().UTC().Format(time.RFC3339), AnnRelease: id, AnnDecision: ""})
}

// Promote makes the canary tag the stable tag and ends the canary.
func (a *App) Promote(ctx context.Context, st State) error {
	p := st.Params
	prev := p["image.tag"]
	p["image.tag"], p["canary.enabled"] = st.CanaryTag, "false"
	return a.patch(ctx, p, map[string]string{AnnPrevious: prev, AnnDecision: "promote:" + st.ReleaseID})
}

// Rollback ends the canary and leaves the stable tag untouched.
func (a *App) Rollback(ctx context.Context, st State, reasons []string) error {
	// Argo CD starts no new sync while one runs, and a bad release's own sync
	// can retry for many minutes waiting on the unhealthy canary. Ending it
	// is what `argocd app terminate-op` does.
	u, err := a.get(ctx)
	if err != nil {
		return err
	}
	if phase, _, _ := unstructured.NestedString(u.Object, "status", "operationState", "phase"); phase == "Running" {
		body := []byte(`{"status":{"operationState":{"phase":"Terminating"}}}`)
		if _, err := a.client.Resource(appGVR).Namespace(a.Namespace).Patch(ctx, a.Name, types.MergePatchType, body, metav1.PatchOptions{}); err != nil {
			return err
		}
	}
	p := st.Params
	p["canary.enabled"] = "false"
	why := strings.Join(reasons, "; ")
	if len(why) > 200 {
		why = why[:200]
	}
	return a.patch(ctx, p, map[string]string{AnnDecision: "rollback:" + st.ReleaseID + ":" + why})
}

func sortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

// Restore sets the stable tag back by hand. Only the negative control uses
// it, to undo what its blind gate promoted.
func (a *App) Restore(ctx context.Context, tag string) error {
	st, err := a.State(ctx)
	if err != nil {
		return err
	}
	p := st.Params
	p["image.tag"], p["canary.enabled"] = tag, "false"
	return a.patch(ctx, p, map[string]string{AnnDecision: "restored:" + tag})
}
