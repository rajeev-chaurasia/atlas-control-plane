// Command yaml2json converts a YAML file to JSON, so scripts can read the
// tenants file without a YAML library.
package main

import (
	"fmt"
	"os"

	"sigs.k8s.io/yaml"
)

func main() {
	raw, err := os.ReadFile(os.Args[1])
	if err == nil {
		raw, err = yaml.YAMLToJSON(raw)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Stdout.Write(raw)
}
