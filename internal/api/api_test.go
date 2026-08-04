package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/testdb"
)

func hash(tok string) string { s := sha256.Sum256([]byte(tok)); return hex.EncodeToString(s[:]) }

func setup(t *testing.T, cfg Config) (*Server, *httptest.Server) {
	s := &store.Store{Pool: testdb.Open(t, "api")}
	ctx := context.Background()
	for _, id := range []string{"a", "b"} {
		s.UpsertTenant(ctx, store.Tenant{ID: id, Namespace: "tenant-" + id, Weight: 1, MaxConcurrent: 2, GPUQuota: 2, MaxQueued: 2, TokenSHA256: hash("tok-" + id)})
	}
	srv := New(s, cfg)
	hs := httptest.NewServer(srv.Handler())
	t.Cleanup(hs.Close)
	return srv, hs
}

func do(t *testing.T, method, url, tok string, body any) (*http.Response, JobView) {
	var buf bytes.Buffer
	if body != nil {
		json.NewEncoder(&buf).Encode(body)
	}
	req, _ := http.NewRequest(method, url, &buf)
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var v JobView
	json.NewDecoder(resp.Body).Decode(&v)
	return resp, v
}

func job(key string) map[string]any {
	return map[string]any{"kind": "training", "name": "mnist", "idempotency_key": key, "gpus": 1, "image": "img:1"}
}

var open = Config{MaxInflight: 8, MaxQueued: 100, Backpressure: true}

func TestSubmitReplayAndIsolation(t *testing.T) {
	_, hs := setup(t, open)
	resp, a := do(t, "POST", hs.URL+"/v1/jobs", "tok-a", job("k"))
	if resp.StatusCode != 201 || a.Namespace != "tenant-a" {
		t.Fatalf("submit: %d %+v", resp.StatusCode, a)
	}
	resp, again := do(t, "POST", hs.URL+"/v1/jobs", "tok-a", job("k"))
	if resp.StatusCode != 200 || again.ID != a.ID || !again.Idempotent {
		t.Fatalf("replay: %d %+v", resp.StatusCode, again)
	}
	if resp, _ := do(t, "GET", hs.URL+"/v1/jobs/"+a.ID, "tok-b", nil); resp.StatusCode != 404 {
		t.Fatalf("other tenant read the job: %d", resp.StatusCode)
	}
	if resp, _ := do(t, "DELETE", hs.URL+"/v1/jobs/"+a.ID, "tok-b", nil); resp.StatusCode != 404 {
		t.Fatalf("other tenant cancelled the job: %d", resp.StatusCode)
	}
	if resp, v := do(t, "DELETE", hs.URL+"/v1/jobs/"+a.ID, "tok-a", nil); resp.StatusCode != 200 || v.State != "CANCELLED" {
		t.Fatalf("cancel: %d %+v", resp.StatusCode, v)
	}
	if resp, _ := do(t, "POST", hs.URL+"/v1/jobs", "nope", job("x")); resp.StatusCode != 401 {
		t.Fatalf("unknown token: %d", resp.StatusCode)
	}
}

func TestTenantQueueBoundIs429(t *testing.T) {
	_, hs := setup(t, open)
	do(t, "POST", hs.URL+"/v1/jobs", "tok-a", job("1"))
	do(t, "POST", hs.URL+"/v1/jobs", "tok-a", job("2"))
	resp, _ := do(t, "POST", hs.URL+"/v1/jobs", "tok-a", job("3"))
	if resp.StatusCode != 429 || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("third into a queue of two: %d", resp.StatusCode)
	}
	// Another tenant is unaffected by a's full queue.
	if resp, _ := do(t, "POST", hs.URL+"/v1/jobs", "tok-b", job("1")); resp.StatusCode != 201 {
		t.Fatalf("b refused because a was full: %d", resp.StatusCode)
	}
}

func TestGlobalDepthSheds(t *testing.T) {
	srv, hs := setup(t, Config{MaxInflight: 8, MaxQueued: 1, Backpressure: true})
	srv.depth.Store(1)
	if resp, _ := do(t, "POST", hs.URL+"/v1/jobs", "tok-a", job("1")); resp.StatusCode != 429 {
		t.Fatalf("submit past the global bound: %d", resp.StatusCode)
	}
}

func TestInflightSaturationSheds(t *testing.T) {
	srv, hs := setup(t, Config{MaxInflight: 1, MaxQueued: 100, Backpressure: true})
	srv.slots <- struct{}{}
	defer srv.release()
	if resp, _ := do(t, "POST", hs.URL+"/v1/jobs", "tok-a", job("1")); resp.StatusCode != 429 {
		t.Fatalf("submit with no free slot: %d", resp.StatusCode)
	}
}

func TestInvalidSpecIs400(t *testing.T) {
	_, hs := setup(t, open)
	bad := job("k")
	bad["gpus"] = 99
	if resp, _ := do(t, "POST", hs.URL+"/v1/jobs", "tok-a", bad); resp.StatusCode != 400 {
		t.Fatalf("invalid spec: %d", resp.StatusCode)
	}
	bad = job("k")
	bad["privileged"] = true
	if resp, _ := do(t, "POST", hs.URL+"/v1/jobs", "tok-a", bad); resp.StatusCode != 400 {
		t.Fatalf("unknown field: %d", resp.StatusCode)
	}
}
