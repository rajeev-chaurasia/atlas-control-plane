package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func fixture(t *testing.T) string {
	dir := filepath.Join(t.TempDir(), "phase")
	os.MkdirAll(dir, 0o755)
	req := "offset_ms,latency_ms,tenant,transport,code,job,replay,key\n"
	for i := 1; i <= 100; i++ {
		req += strings.Join([]string{"0", itoa(i), "t1", "http", "201", "j" + itoa(i), "false", "k" + itoa(i)}, ",") + "\n"
	}
	req += "0,500,t1,grpc,grpc_ResourceExhausted,,false,kx\n"
	req += "0,3,t1,grpc,grpc_OK,j1,true,k1\n"
	os.WriteFile(filepath.Join(dir, "requests.csv"), []byte(req), 0o644)
	os.WriteFile(filepath.Join(dir, "timeline.csv"), []byte("offset_s,queued,admitted,running,succeeded,failed,cancelled,running_gpus\n0,5,0,10,0,0,0,4\n1,0,0,20,0,0,0,8\n"), 0o644)
	return dir
}

func itoa(i int) string { b, _ := json.Marshal(i); return string(b) }

func TestNearestRankAndCounts(t *testing.T) {
	s, err := summarize(fixture(t))
	if err != nil {
		t.Fatal(err)
	}
	// 101 successful samples: 1..100 and a 3 ms replay.
	if s.SubmitLatency.Count != 101 || s.SubmitLatency.P99 != 99 || s.SubmitLatency.Max != 100 {
		t.Fatalf("latency %+v", s.SubmitLatency)
	}
	if s.Requests.Accepted != 100 || s.Requests.Replayed != 1 || s.Requests.Shed != 1 || s.ReplayMismatches != 0 {
		t.Fatalf("requests %+v mismatches %d", s.Requests, s.ReplayMismatches)
	}
	if s.Timeline.MaxRunning != 20 || s.Timeline.SaturatedSeconds != 1 || s.Timeline.MedianRunningSaturated != 10 {
		t.Fatalf("timeline %+v", s.Timeline)
	}
}

// The validator has to be able to fail: an edited summary and an edited raw
// file must each be caught.
func TestTamperingIsCaught(t *testing.T) {
	dir := fixture(t)
	s, _ := summarize(dir)
	b, _ := json.MarshalIndent(s, "", "  ")
	os.WriteFile(filepath.Join(dir, "summary.json"), append(b, '\n'), 0o644)
	if err := writeManifest(dir); err != nil {
		t.Fatal(err)
	}
	if err := checkManifest(dir); err != nil {
		t.Fatalf("clean dir failed: %v", err)
	}
	raw, _ := os.ReadFile(filepath.Join(dir, "requests.csv"))
	os.WriteFile(filepath.Join(dir, "requests.csv"), []byte(strings.Replace(string(raw), ",99,", ",9,", 1)), 0o644)
	if err := checkManifest(dir); err == nil {
		t.Fatal("an edited raw file passed the manifest")
	}
	again, _ := summarize(dir)
	if again.SubmitLatency == s.SubmitLatency {
		t.Fatal("an edited raw file did not change the recomputed summary")
	}
}
