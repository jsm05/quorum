//go:build quorum_bugs

package raftsim

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jsm05/quorum/internal/bugs"
	"github.com/jsm05/quorum/internal/check"
)

// plantedBugs lists the Raft-level planted bugs and the run that should
// expose each one (TEST_SPEC section 5).
var plantedBugs = []struct {
	id     bugs.ID
	what   string
	config func(seed uint64) Config
	budget int
	// scripted names a unit test that catches the bug when random seeds may
	// not (TEST_SPEC allows this for B04). Missing it in random seeds is
	// then reported, not failed.
	scripted string
}{
	{bugs.B04, "leader commits an earlier-term entry by counting replicas", mixedLoad, 3000, "raft.TestFigure8"},
	{bugs.B05, "vote sent before it is persisted", func(seed uint64) Config {
		return electionConfig(seed, 3+2*int(seed%2))
	}, 20000, ""},
	{bugs.B06, "follower acknowledges entries before persisting them", mixedLoad, 3000, ""},
	{bugs.B07, "vote granted without the log up-to-date check", mixedLoad, 3000, ""},
	{bugs.B08, "conflicting log suffix not truncated", mixedLoad, 3000, ""},
}

// mixedLoad alternates crash-heavy and partition-heavy runs with load.
func mixedLoad(seed uint64) Config {
	profile := "crash-heavy"
	if seed%2 == 0 {
		profile = "partition-heavy"
	}
	return replicationConfig(seed, 3+2*int(seed/2%2), profile)
}

// TestPlantedBugs turns on one bug at a time and runs seeds until the
// invariants catch it. Every bug must be caught within its budget.
//
//	go test -tags quorum_bugs -run TestPlantedBugs -v ./internal/raftsim/
//
// With QUORUM_WRITE_RESULTS=1 it writes results/raft-planted-bugs.md.
func TestPlantedBugs(t *testing.T) {
	defer bugs.Set()
	var rows []string
	for _, pb := range plantedBugs {
		bugs.Set(pb.id)
		caughtAt, how := 0, ""
		for seed := uint64(1); seed <= uint64(pb.budget); seed++ {
			r := Execute(pb.config(seed))
			if r.Verdict == check.Illegal {
				caughtAt, how = int(seed), r.Violation
				break
			}
		}
		if caughtAt == 0 {
			if pb.scripted != "" {
				t.Logf("%s: not caught in %d random seeds; caught by the scripted test %s", pb.id, pb.budget, pb.scripted)
				rows = append(rows, fmt.Sprintf("| %s | %s | scripted only | | not caught in %d random seeds; `%s` fails with it on |", pb.id, pb.what, pb.budget, pb.scripted))
				continue
			}
			t.Errorf("%s (%s): not caught in %d seeds", pb.id, pb.what, pb.budget)
			rows = append(rows, fmt.Sprintf("| %s | %s | no | | not caught in %d seeds |", pb.id, pb.what, pb.budget))
			continue
		}
		check := how
		if i := strings.Index(how, ": "); i >= 0 {
			check = how[i+2:]
		}
		t.Logf("%s caught at seed %d: %s", pb.id, caughtAt, how)
		rows = append(rows, fmt.Sprintf("| %s | %s | yes | %d | %s |", pb.id, pb.what, caughtAt, check))
	}
	if os.Getenv("QUORUM_WRITE_RESULTS") == "1" {
		var b strings.Builder
		b.WriteString("# Raft planted bugs\n\n")
		fmt.Fprintf(&b, "Code commit: `%s`. Regenerate with `make bugs-results`.\n\n", os.Getenv("QUORUM_COMMIT"))
		b.WriteString("Each bug is switched on alone (build tag `quorum_bugs`) and seeds are run from 1 until the first violation. ")
		b.WriteString("Only the black-box invariants are on (the T3.14 persist-order check is off), so nothing here is caught by a check written for that bug.\n\n")
		b.WriteString("| Bug | What it does | Caught | First seed | First violation |\n|---|---|---|---|---|\n")
		for _, r := range rows {
			b.WriteString(r + "\n")
		}
		path := filepath.Join("..", "..", "results", "raft-planted-bugs.md")
		if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}
