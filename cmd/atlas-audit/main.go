// Command atlas-audit checks ownership across the cluster and the ledger and
// prints a JSON report. It exits 1 when any violation is found, so a run can
// gate on it. Given -recording, the gzipped output of a recorder that ran for
// the whole run, it also judges objects that were deleted before the end.
package main

import (
	"compress/gzip"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/audit"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/run"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
)

func main() {
	db := flag.String("db", run.Env("ATLAS_DATABASE_URL", "postgres:///atlas?sslmode=disable"), "Postgres URL")
	kubeconfig := flag.String("kubeconfig", os.Getenv("KUBECONFIG"), "kubeconfig; in-cluster when empty")
	out := flag.String("out", "", "also write the report here")
	recording := flag.String("recording", "", "gzipped object recording from atlas-load -record")
	flag.Parse()
	ctx, cancel := run.Context()
	defer cancel()

	pool, err := store.Open(ctx, *db, 4)
	check(err)
	defer pool.Close()
	var cfg *rest.Config
	if *kubeconfig == "" {
		cfg, err = rest.InClusterConfig()
	} else {
		cfg, err = clientcmd.BuildConfigFromFlags("", *kubeconfig)
	}
	check(err)
	cfg.QPS, cfg.Burst = 50, 100
	kube, err := kubernetes.NewForConfig(cfg)
	check(err)

	var rec io.Reader
	if *recording != "" {
		f, err := os.Open(*recording)
		check(err)
		defer f.Close()
		zr, err := gzip.NewReader(f)
		check(err)
		rec = zr
	}
	rep, err := audit.Run(ctx, pool, kube, rec)
	check(err)
	b, _ := json.MarshalIndent(rep, "", "  ")
	fmt.Println(string(b))
	if *out != "" {
		check(os.WriteFile(*out, append(b, '\n'), 0o644))
	}
	if rep.Total > 0 {
		os.Exit(1)
	}
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
}
