package release

import (
	"context"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
)

func app() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "argoproj.io/v1alpha1", "kind": "Application",
		"metadata": map[string]any{"name": "atlas", "namespace": "argocd"},
		"spec": map[string]any{"source": map[string]any{"helm": map[string]any{"parameters": []any{
			map[string]any{"name": "image.tag", "value": "v1"},
			map[string]any{"name": "controller.replicas", "value": "2"},
		}}}},
	}}
}

func client() *App {
	s := runtime.NewScheme()
	c := fake.NewSimpleDynamicClientWithCustomListKinds(s, map[schema.GroupVersionResource]string{appGVR: "ApplicationList"}, app())
	return New(c, "argocd", "atlas")
}

func TestCanaryPromoteKeepsOtherParameters(t *testing.T) {
	a, ctx := client(), context.Background()
	if err := a.Start(ctx, "v2", "r1"); err != nil {
		t.Fatal(err)
	}
	if err := a.Start(ctx, "v3", "r2"); err == nil {
		t.Fatal("a second canary started over the first")
	}
	st, _ := a.State(ctx)
	if !st.Canary || st.CanaryTag != "v2" || st.StableTag != "v1" || st.Started.IsZero() {
		t.Fatalf("after start: %+v", st)
	}
	if err := a.Promote(ctx, st); err != nil {
		t.Fatal(err)
	}
	st, _ = a.State(ctx)
	if st.Canary || st.StableTag != "v2" || st.Params["controller.replicas"] != "2" || st.Decision != "promote:r1" {
		t.Fatalf("after promote: %+v", st)
	}
}

func TestRollbackLeavesStableAlone(t *testing.T) {
	a, ctx := client(), context.Background()
	a.Start(ctx, "bad", "r1")
	st, _ := a.State(ctx)
	if err := a.Rollback(ctx, st, []string{"canary restarted 2 times"}); err != nil {
		t.Fatal(err)
	}
	st, _ = a.State(ctx)
	if st.Canary || st.StableTag != "v1" || !strings.HasPrefix(st.Decision, "rollback:r1:canary restarted") {
		t.Fatalf("after rollback: %+v", st)
	}
}
