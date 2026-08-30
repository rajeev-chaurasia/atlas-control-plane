// Command validate_evidence computes each evidence phase's summary from its
// raw files, and checks that committed summaries and manifests still match.
//
//	go run ./script/validate_evidence summarize evidence/ownership
//	go run ./script/validate_evidence check evidence/*/
//
// Percentiles are nearest rank over every recorded sample, with no
// interpolation, so anyone can reproduce them with a sort and an index.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

type Latency struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	Max   float64 `json:"max_ms"`
}

type Summary struct {
	Phase    string          `json:"phase"`
	Run      json.RawMessage `json:"run"`
	Requests struct {
		Total         int `json:"total"`
		Accepted      int `json:"accepted"`
		Replayed      int `json:"replayed"`
		Shed          int `json:"shed"`
		ClientErrors  int `json:"client_errors"`
		ServerErrors  int `json:"server_errors"`
		GeneratorFull int `json:"generator_full"`
		HTTP          int `json:"http"`
		GRPC          int `json:"grpc"`
	} `json:"requests"`
	DistinctJobs      int     `json:"distinct_jobs"`
	TenantsSubmitting int     `json:"tenants_submitting"`
	ReplayMismatches  int     `json:"replay_mismatches"`
	SubmitLatency     Latency `json:"submit_latency_successful"`
	AllLatency        Latency `json:"submit_latency_all_responses"`
	Timeline          *Timing `json:"timeline,omitempty"`
	ControllerKills   int     `json:"controller_kills"`
	// FenceRejections counts stale writes refused, by where they were
	// refused, from Prometheus over the run.
	FenceRejections map[string]int `json:"fence_rejections,omitempty"`
	Audit           *Audit         `json:"audit,omitempty"`
	Chaos           *Chaos         `json:"chaos,omitempty"`
	GPU             *GPU           `json:"gpu,omitempty"`
	Files           []string       `json:"files"`
}

type Timing struct {
	Seconds                int     `json:"seconds"`
	MaxRunning             int     `json:"max_running"`
	MaxRunningGPUs         int     `json:"max_running_gpus"`
	MaxQueued              int     `json:"max_queued"`
	SaturatedSeconds       int     `json:"saturated_seconds"`
	MedianRunningSaturated float64 `json:"median_running_while_saturated"`
	MinRunningSaturated    int     `json:"min_running_while_saturated"`
}

// GPU is what the workloads on the GPU node reported about the device,
// next to the job state Atlas recorded for them.
type GPU struct {
	NodeType    string  `json:"node_type"`
	TrainState  string  `json:"train_state"`
	TrainDevice string  `json:"train_device"`
	TrainCUDA   bool    `json:"train_cuda_available"`
	Steps       int     `json:"steps"`
	FirstLoss   float64 `json:"first_loss"`
	LastLoss    float64 `json:"last_loss"`
	ServeState  string  `json:"serve_state"`
	ServeDevice string  `json:"serve_device"`
	ServeCUDA   bool    `json:"serve_cuda_available"`
	Predictions int     `json:"predictions"`
}

func gpu(dir string) *GPU {
	var train struct {
		Device    string  `json:"device"`
		CUDA      bool    `json:"cuda_available"`
		Steps     int     `json:"steps"`
		FirstLoss float64 `json:"first_loss"`
		LastLoss  float64 `json:"last_loss"`
	}
	var serve struct {
		Device      string `json:"device"`
		CUDA        bool   `json:"cuda_available"`
		Predictions []int  `json:"predictions"`
	}
	var trainJob, serveJob struct {
		State string `json:"state"`
	}
	for f, v := range map[string]any{"train-result.json": &train, "serve-result.json": &serve, "train-job.json": &trainJob, "serve-job.json": &serveJob} {
		b, err := os.ReadFile(filepath.Join(dir, f))
		if err != nil || json.Unmarshal(b, v) != nil {
			return nil
		}
	}
	node, _ := os.ReadFile(filepath.Join(dir, "train-node-type.txt"))
	return &GPU{
		NodeType: strings.TrimSpace(string(node)), TrainState: trainJob.State, TrainDevice: train.Device, TrainCUDA: train.CUDA,
		Steps: train.Steps, FirstLoss: train.FirstLoss, LastLoss: train.LastLoss,
		ServeState: serveJob.State, ServeDevice: serve.Device, ServeCUDA: serve.CUDA, Predictions: len(serve.Predictions),
	}
}

type Chaos struct {
	Injections  int                  `json:"injections"`
	Recovered   int                  `json:"recovered"`
	ByCategory  map[string]*Category `json:"by_category"`
	Unrecovered []string             `json:"unrecovered"`
}

type Category struct {
	Injections int     `json:"injections"`
	Recovered  int     `json:"recovered"`
	P50S       float64 `json:"recovery_p50_seconds"`
	MaxS       float64 `json:"recovery_max_seconds"`
	seconds    []float64
}

type Audit struct {
	Jobs        int            `json:"jobs"`
	Objects     int            `json:"objects"`
	Transitions int            `json:"transitions"`
	Total       int            `json:"total_violations"`
	Violations  map[string]int `json:"violations"`
	States      map[string]int `json:"jobs_by_state"`
	Recording   *Recording     `json:"recording,omitempty"`
}

// Recording is present when the audit judged a recording of every object
// written during the run, not only what was left at the end.
type Recording struct {
	Events int `json:"events"`
	Gaps   int `json:"gaps"`
}

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "usage: validate_evidence summarize|check DIR...")
		os.Exit(2)
	}
	failed := false
	for _, dir := range os.Args[2:] {
		dir = filepath.Clean(dir)
		s, err := summarize(dir)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", dir, err)
			failed = true
			continue
		}
		b, _ := json.MarshalIndent(s, "", "  ")
		b = append(b, '\n')
		switch os.Args[1] {
		case "summarize":
			must(os.WriteFile(filepath.Join(dir, "summary.json"), b, 0o644))
			must(writeManifest(dir))
			fmt.Printf("%s: summarized\n", dir)
		case "check":
			committed, err := os.ReadFile(filepath.Join(dir, "summary.json"))
			if err != nil || !bytes.Equal(committed, b) {
				fmt.Fprintf(os.Stderr, "%s: summary.json does not match its raw files\n", dir)
				failed = true
				continue
			}
			if err := checkManifest(dir); err != nil {
				fmt.Fprintf(os.Stderr, "%s: %v\n", dir, err)
				failed = true
				continue
			}
			fmt.Printf("%s: ok\n", dir)
		}
	}
	if failed {
		os.Exit(1)
	}
}

func summarize(dir string) (*Summary, error) {
	s := &Summary{Phase: filepath.Base(dir)}
	if b, err := os.ReadFile(filepath.Join(dir, "run.json")); err == nil {
		var compact bytes.Buffer
		json.Compact(&compact, b)
		s.Run = compact.Bytes()
	}
	if b, err := os.ReadFile(filepath.Join(dir, "injections.jsonl")); err == nil {
		s.Chaos = chaos(b)
	}
	s.GPU = gpu(dir)
	rows, err := readCSV(filepath.Join(dir, "requests.csv"))
	if err != nil && s.Chaos == nil && s.GPU == nil {
		return nil, err
	}
	var ok, all []float64
	jobs, tenants := map[string]bool{}, map[string]bool{}
	byKey := map[string]string{}
	for _, r := range rows {
		lat, _ := strconv.ParseFloat(r["latency_ms"], 64)
		code := r["code"]
		s.Requests.Total++
		if r["transport"] == "grpc" {
			s.Requests.GRPC++
		} else {
			s.Requests.HTTP++
		}
		tenants[r["tenant"]] = true
		success := code == "201" || code == "200" || code == "grpc_OK"
		switch {
		case code == "generator_full":
			s.Requests.GeneratorFull++
			continue
		case success && r["replay"] == "true":
			s.Requests.Replayed++
		case success:
			s.Requests.Accepted++
		case code == "429" || code == "grpc_ResourceExhausted":
			s.Requests.Shed++
		case strings.HasPrefix(code, "4") || code == "grpc_InvalidArgument" || code == "grpc_AlreadyExists" || code == "grpc_Unauthenticated" || code == "grpc_NotFound":
			s.Requests.ClientErrors++
		default:
			s.Requests.ServerErrors++
		}
		all = append(all, lat)
		if success {
			ok = append(ok, lat)
			jobs[r["job"]] = true
			if prev, seen := byKey[r["tenant"]+"/"+r["key"]]; seen && prev != r["job"] {
				s.ReplayMismatches++
			} else {
				byKey[r["tenant"]+"/"+r["key"]] = r["job"]
			}
		}
	}
	s.DistinctJobs, s.TenantsSubmitting = len(jobs), len(tenants)
	s.SubmitLatency, s.AllLatency = latency(ok), latency(all)

	if tl, err := readCSV(filepath.Join(dir, "timeline.csv")); err == nil && len(tl) > 0 {
		t := &Timing{Seconds: len(tl)}
		var sat []float64
		t.MinRunningSaturated = math.MaxInt
		for _, r := range tl {
			run, _ := strconv.Atoi(r["running"])
			gpus, _ := strconv.Atoi(r["running_gpus"])
			q, _ := strconv.Atoi(r["queued"])
			t.MaxRunning = max(t.MaxRunning, run)
			t.MaxRunningGPUs = max(t.MaxRunningGPUs, gpus)
			t.MaxQueued = max(t.MaxQueued, q)
			// Saturated: work was waiting while the sample was taken.
			if q > 0 {
				sat = append(sat, float64(run))
				t.MinRunningSaturated = min(t.MinRunningSaturated, run)
			}
		}
		t.SaturatedSeconds = len(sat)
		if len(sat) > 0 {
			sort.Float64s(sat)
			t.MedianRunningSaturated = rank(sat, 0.5)
		} else {
			t.MinRunningSaturated = 0
		}
		s.Timeline = t
	}
	if b, err := os.ReadFile(filepath.Join(dir, "fence_rejections.json")); err == nil {
		var q struct {
			Data struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
					Value  [2]any            `json:"value"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(b, &q); err != nil {
			return nil, fmt.Errorf("fence_rejections.json: %w", err)
		}
		s.FenceRejections = map[string]int{}
		for _, r := range q.Data.Result {
			v, _ := r.Value[1].(string)
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return nil, fmt.Errorf("fence_rejections.json: %w", err)
			}
			s.FenceRejections[r.Metric["at"]] = int(math.Round(f))
		}
	}
	if k, err := readCSV(filepath.Join(dir, "kills.csv")); err == nil {
		s.ControllerKills = len(k)
	}
	if b, err := os.ReadFile(filepath.Join(dir, "audit.json")); err == nil {
		var a struct {
			Jobs        int            `json:"jobs"`
			Objects     int            `json:"objects"`
			Transitions int            `json:"transitions"`
			Total       int            `json:"total_violations"`
			Violations  map[string]int `json:"violations"`
			States      map[string]int `json:"jobs_by_state"`
			Recorded    bool           `json:"recorded"`
			Events      int            `json:"recorded_events"`
			Gaps        int            `json:"recording_gaps"`
		}
		if err := json.Unmarshal(b, &a); err != nil {
			return nil, fmt.Errorf("audit.json: %w", err)
		}
		s.Audit = &Audit{Jobs: a.Jobs, Objects: a.Objects, Transitions: a.Transitions, Total: a.Total, Violations: a.Violations, States: a.States}
		if a.Recorded {
			s.Audit.Recording = &Recording{Events: a.Events, Gaps: a.Gaps}
		}
	}
	for _, f := range rawFiles(dir) {
		s.Files = append(s.Files, filepath.Base(f))
	}
	return s, nil
}

func chaos(b []byte) *Chaos {
	c := &Chaos{ByCategory: map[string]*Category{}, Unrecovered: []string{}}
	for _, line := range bytes.Split(bytes.TrimSpace(b), []byte("\n")) {
		var inj struct {
			ID         int     `json:"id"`
			Category   string  `json:"category"`
			Kind       string  `json:"kind"`
			Recovered  bool    `json:"recovered"`
			RecoveredS float64 `json:"recovery_seconds"`
			Detail     string  `json:"detail"`
		}
		if json.Unmarshal(line, &inj) != nil {
			continue
		}
		cat := c.ByCategory[inj.Category]
		if cat == nil {
			cat = &Category{}
			c.ByCategory[inj.Category] = cat
		}
		c.Injections++
		cat.Injections++
		if inj.Recovered {
			c.Recovered++
			cat.Recovered++
			cat.seconds = append(cat.seconds, inj.RecoveredS)
		} else {
			c.Unrecovered = append(c.Unrecovered, fmt.Sprintf("%d %s: %s", inj.ID, inj.Kind, inj.Detail))
		}
	}
	for _, cat := range c.ByCategory {
		if len(cat.seconds) > 0 {
			sort.Float64s(cat.seconds)
			cat.P50S, cat.MaxS = rank(cat.seconds, 0.5), cat.seconds[len(cat.seconds)-1]
		}
	}
	return c
}

func latency(v []float64) Latency {
	if len(v) == 0 {
		return Latency{}
	}
	sort.Float64s(v)
	return Latency{Count: len(v), P50: rank(v, 0.50), P95: rank(v, 0.95), P99: rank(v, 0.99), Max: v[len(v)-1]}
}

// rank is the nearest-rank percentile of sorted v.
func rank(v []float64, p float64) float64 {
	i := int(math.Ceil(p*float64(len(v)))) - 1
	return v[max(i, 0)]
}

func readCSV(path string) ([]map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := csv.NewReader(f)
	head, err := r.Read()
	if err != nil {
		return nil, err
	}
	var out []map[string]string
	for {
		rec, err := r.Read()
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		m := make(map[string]string, len(head))
		for i, h := range head {
			m[h] = rec[i]
		}
		out = append(out, m)
	}
}

// rawFiles are what the manifest covers: everything in the phase directory
// except the manifest itself.
func rawFiles(dir string) []string {
	var out []string
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if e.IsDir() || e.Name() == "SHA256SUMS" || e.Name() == "summary.json" {
			continue
		}
		out = append(out, filepath.Join(dir, e.Name()))
	}
	sort.Strings(out)
	return out
}

func writeManifest(dir string) error {
	var buf bytes.Buffer
	files := append(rawFiles(dir), filepath.Join(dir, "summary.json"))
	sort.Strings(files)
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(b)
		fmt.Fprintf(&buf, "%s  %s\n", hex.EncodeToString(sum[:]), filepath.Base(f))
	}
	return os.WriteFile(filepath.Join(dir, "SHA256SUMS"), buf.Bytes(), 0o644)
}

func checkManifest(dir string) error {
	want, err := os.ReadFile(filepath.Join(dir, "SHA256SUMS"))
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	files := append(rawFiles(dir), filepath.Join(dir, "summary.json"))
	sort.Strings(files)
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(b)
		fmt.Fprintf(&buf, "%s  %s\n", hex.EncodeToString(sum[:]), filepath.Base(f))
	}
	if !bytes.Equal(buf.Bytes(), want) {
		return fmt.Errorf("SHA256SUMS does not match the files")
	}
	return nil
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
