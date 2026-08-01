// Command check_layers fails when a package imports across a boundary the
// design depends on. Admission and lifecycle decisions are pure functions of
// their inputs so that they can be tested exhaustively without a cluster or a
// database; one convenient import of client-go would quietly end that.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

const module = "github.com/rajeev-chaurasia/atlas-control-plane/"

// pure packages may import only the standard library and other pure packages.
var pure = map[string]bool{
	"internal/spec":      true,
	"internal/admission": true,
	"internal/lifecycle": true,
}

// forbidden lists import prefixes a package may never use, pure or not.
var forbidden = map[string][]string{
	// The gate decides from Prometheus alone; letting it read Postgres would
	// let a release vouch for itself through the state it just wrote.
	"internal/gate": {module + "internal/store"},
}

type pkg struct {
	ImportPath string
	Imports    []string
}

func main() {
	out, err := exec.Command("go", "list", "-json", "./...").Output()
	if err != nil {
		fmt.Fprintln(os.Stderr, "go list:", err)
		os.Exit(2)
	}
	var violations []string
	dec := json.NewDecoder(bufio.NewReader(bytes.NewReader(out)))
	for dec.More() {
		var p pkg
		if err := dec.Decode(&p); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		rel := strings.TrimPrefix(p.ImportPath, module)
		for _, imp := range p.Imports {
			if pure[rel] && !isStd(imp) && !pure[strings.TrimPrefix(imp, module)] {
				violations = append(violations, fmt.Sprintf("%s imports %s, but it must stay pure", rel, imp))
			}
			for _, bad := range forbidden[rel] {
				if strings.HasPrefix(imp, bad) {
					violations = append(violations, fmt.Sprintf("%s must not import %s", rel, imp))
				}
			}
		}
	}
	if len(violations) > 0 {
		fmt.Fprintln(os.Stderr, strings.Join(violations, "\n"))
		os.Exit(1)
	}
	fmt.Println("layers ok")
}

// isStd reports whether an import path is in the standard library, which is
// the only kind of path whose first element has no dot.
func isStd(path string) bool {
	first, _, _ := strings.Cut(path, "/")
	return !strings.Contains(first, ".")
}
