// Command atlasctl administers Atlas: tenant records, and the rendered
// admission policies the Helm chart ships.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/clientcmd"

	"sigs.k8s.io/yaml"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/fence"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/release"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/run"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
)

const usage = `usage:
  atlasctl tenants -f FILE [-db URL]   create or update tenants from a YAML list
  atlasctl fence-policy [-ns NS]       print the fence admission policies
  atlasctl gen-tenants -n N [-gpus G]  print N tenants with fresh random tokens
  atlasctl release -tag TAG [-id ID]   start a canary of TAG through Argo CD`

// TenantFile is one entry of the tenants file. The token is hashed before it
// is stored; the file itself is the only place it exists in the clear.
type TenantFile struct {
	ID            string `json:"id"`
	Weight        int    `json:"weight"`
	MaxConcurrent int    `json:"max_concurrent"`
	GPUQuota      int    `json:"gpu_quota"`
	MaxQueued     int    `json:"max_queued"`
	Token         string `json:"token"`
}

var tenantID = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,30}[a-z0-9])?$`)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	switch os.Args[1] {
	case "tenants":
		fs := flag.NewFlagSet("tenants", flag.ExitOnError)
		file := fs.String("f", "", "tenants YAML")
		db := fs.String("db", run.Env("ATLAS_DATABASE_URL", "postgres:///atlas?sslmode=disable"), "Postgres URL")
		fs.Parse(os.Args[2:])
		check(tenants(*file, *db))
	case "fence-policy":
		fs := flag.NewFlagSet("fence-policy", flag.ExitOnError)
		ns := fs.String("ns", fence.SystemNS, "namespace the controller runs in")
		fs.Parse(os.Args[2:])
		out, err := fence.YAML(*ns)
		check(err)
		os.Stdout.Write(out)
	case "gen-tenants":
		fs := flag.NewFlagSet("gen-tenants", flag.ExitOnError)
		n := fs.Int("n", 96, "tenants")
		gpus := fs.Int("gpus", 8, "GPU quota of the largest tier")
		queued := fs.Int("max-queued", 400, "queued jobs per tenant")
		fs.Parse(os.Args[2:])
		check(genTenants(*n, *gpus, *queued))
	case "release":
		fs := flag.NewFlagSet("release", flag.ExitOnError)
		tag := fs.String("tag", "", "image tag to canary")
		id := fs.String("id", "", "release id recorded on the Application; defaults to the tag and time")
		kubeconfig := fs.String("kubeconfig", os.Getenv("KUBECONFIG"), "kubeconfig")
		fs.Parse(os.Args[2:])
		if *tag == "" {
			check(fmt.Errorf("-tag is required"))
		}
		if *id == "" {
			*id = fmt.Sprintf("%s-%d", *tag, time.Now().Unix())
		}
		if *kubeconfig == "" {
			*kubeconfig = filepath.Join(os.Getenv("HOME"), ".kube", "config")
		}
		cfg, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)
		check(err)
		check(release.New(dynamic.NewForConfigOrDie(cfg), "argocd", "atlas").Start(context.Background(), *tag, *id))
		fmt.Println("canary started:", *id)
	default:
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
}

func tenants(file, db string) error {
	raw, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	var ts []TenantFile
	if err := yaml.UnmarshalStrict(raw, &ts); err != nil {
		return err
	}
	ctx := context.Background()
	pool, err := run.Database(ctx, db, 4)
	if err != nil {
		return err
	}
	defer pool.Close()
	s := &store.Store{Pool: pool}
	for _, t := range ts {
		if !tenantID.MatchString(t.ID) || t.Weight < 1 || len(t.Token) < 16 {
			return fmt.Errorf("tenant %q: id must be a short DNS label, weight at least 1, token at least 16 characters", t.ID)
		}
		sum := sha256.Sum256([]byte(t.Token))
		if err := s.UpsertTenant(ctx, store.Tenant{
			ID: t.ID, Namespace: fence.TenantPrefix + t.ID, Weight: t.Weight, MaxConcurrent: t.MaxConcurrent,
			GPUQuota: t.GPUQuota, MaxQueued: t.MaxQueued, TokenSHA256: hex.EncodeToString(sum[:]),
		}); err != nil {
			return fmt.Errorf("tenant %s: %w", t.ID, err)
		}
	}
	fmt.Printf("%d tenants applied\n", len(ts))
	return nil
}

// genTenants writes a tiered tenant set: one in four tenants is large, one
// in four medium, the rest small, so that weights and quotas differ enough
// for fairness to be visible in the results.
func genTenants(n, gpus, queued int) error {
	tiers := []struct{ weight, concurrent, gpuDiv int }{{4, 64, 1}, {2, 32, 2}, {1, 16, 4}, {1, 16, 4}}
	var ts []TenantFile
	for i := 0; i < n; i++ {
		tier := tiers[i%len(tiers)]
		tok := make([]byte, 24)
		if _, err := rand.Read(tok); err != nil {
			return err
		}
		ts = append(ts, TenantFile{
			ID: fmt.Sprintf("t%03d", i), Weight: tier.weight, MaxConcurrent: tier.concurrent,
			GPUQuota: max(gpus/tier.gpuDiv, 1), MaxQueued: queued, Token: hex.EncodeToString(tok),
		})
	}
	out, err := yaml.Marshal(ts)
	if err != nil {
		return err
	}
	_, err = os.Stdout.Write(out)
	return err
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
