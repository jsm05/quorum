// Command lint-core checks that Quorum's deterministic core stays
// deterministic (MILESTONES, code rule 1).
//
// In the core packages (raft, node, kv, lsm, wal) it rejects:
//   - go statements (no goroutines),
//   - importing sync, os, net or net/http (no locks, no direct OS or network),
//   - reading the wall clock or sleeping (time.Now, time.Since, time.Sleep,
//     time.After, time.Tick, time.NewTimer, time.NewTicker, time.Until),
//   - the global random source (math/rand, or top-level math/rand/v2
//     functions such as rand.IntN). A seeded *rand.Rand passed in is fine.
//
// Test files are not checked. Usage: lint-core [dir ...]; with no arguments
// it checks the core packages that exist under internal/.
package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

var corePackages = []string{"raft", "node", "kv", "lsm", "wal"}

var bannedImports = map[string]string{
	"sync":        "locks have no place in single-threaded core code",
	"os":          "core code reaches the disk through vfs only",
	"net":         "core code reaches the network through its driver only",
	"net/http":    "core code reaches the network through its driver only",
	"math/rand":   "use a seeded *rand.Rand from math/rand/v2, passed in",
	"crypto/rand": "use a seeded *rand.Rand from math/rand/v2, passed in",
}

var bannedTime = map[string]bool{
	"Now": true, "Since": true, "Until": true, "Sleep": true, "After": true,
	"AfterFunc": true, "Tick": true, "NewTimer": true, "NewTicker": true,
}

// allowedRandV2 are the math/rand/v2 names that do not touch the global source.
var allowedRandV2 = map[string]bool{
	"New": true, "NewPCG": true, "NewChaCha8": true, "Rand": true, "Source": true, "PCG": true,
}

func main() {
	dirs := os.Args[1:]
	if len(dirs) == 0 {
		for _, p := range corePackages {
			d := filepath.Join("internal", p)
			if st, err := os.Stat(d); err == nil && st.IsDir() {
				dirs = append(dirs, d)
			}
		}
	}
	var all []string
	for _, d := range dirs {
		findings, err := checkDir(d)
		if err != nil {
			fmt.Fprintln(os.Stderr, "lint-core:", err)
			os.Exit(2)
		}
		all = append(all, findings...)
	}
	for _, f := range all {
		fmt.Println(f)
	}
	if len(all) > 0 {
		fmt.Fprintf(os.Stderr, "lint-core: %d problem(s) in core packages\n", len(all))
		os.Exit(1)
	}
	fmt.Printf("lint-core: ok (%s)\n", strings.Join(dirs, ", "))
}

// checkDir returns one line per problem in the non-test Go files of dir.
func checkDir(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []string
	fset := token.NewFileSet()
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
		if err != nil {
			return nil, err
		}
		out = append(out, checkFile(fset, file)...)
	}
	sort.Strings(out)
	return out, nil
}

func checkFile(fset *token.FileSet, f *ast.File) []string {
	var out []string
	report := func(pos token.Pos, msg string) {
		out = append(out, fmt.Sprintf("%s: %s", fset.Position(pos), msg))
	}

	// Local names of the imports we care about.
	local := map[string]string{} // local name -> import path
	for _, imp := range f.Imports {
		p, _ := strconv.Unquote(imp.Path.Value)
		if why, bad := bannedImports[p]; bad {
			report(imp.Pos(), fmt.Sprintf("imports %q: %s", p, why))
		}
		name := filepath.Base(p)
		if p == "math/rand/v2" {
			name = "rand"
		}
		if imp.Name != nil {
			name = imp.Name.Name
		}
		local[name] = p
	}

	ast.Inspect(f, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.GoStmt:
			report(n.Pos(), "go statement: core code must not start goroutines")
		case *ast.SelectorExpr:
			pkg, ok := n.X.(*ast.Ident)
			if !ok {
				return true
			}
			switch local[pkg.Name] {
			case "time":
				if bannedTime[n.Sel.Name] {
					report(n.Pos(), fmt.Sprintf("time.%s: core code must not read the wall clock or sleep", n.Sel.Name))
				}
			case "math/rand/v2":
				if !allowedRandV2[n.Sel.Name] {
					report(n.Pos(), fmt.Sprintf("rand.%s uses the global random source: use a seeded *rand.Rand", n.Sel.Name))
				}
			}
		}
		return true
	})
	return out
}
