// Command atlasctl administers Atlas: tenant records, and the rendered
// admission policies the Helm chart ships.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"os"
	"regexp"

	"sigs.k8s.io/yaml"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/fence"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/run"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
)

const usage = `usage:
  atlasctl tenants -f FILE [-db URL]   create or update tenants from a YAML list
  atlasctl fence-policy [-ns NS]       print the fence admission policies`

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

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
