package check

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// genConfig describes one generated history.
type genConfig struct {
	seed    uint64
	clients int
	keys    int
	ops     int
}

// generate drives a fake store with concurrent clients and records the
// history. Everything is single-threaded and seeded: a scheduler picks which
// client moves next, so operations overlap in a different, repeatable way
// for every seed.
func generate(cfg genConfig, newStore func(*rand.Rand) fakeStore) []Op {
	sched := rand.New(rand.NewPCG(cfg.seed, 1))
	store := newStore(rand.New(rand.NewPCG(cfg.seed, 2)))
	wl := NewWorkload(rand.New(rand.NewPCG(cfg.seed, 3)), cfg.keys)
	rec := NewRecorder()

	type clientState struct {
		busy bool
		id   OpID
		in   Input
	}
	clients := make([]clientState, cfg.clients)
	started, busy := 0, 0

	for started < cfg.ops || busy > 0 {
		if sched.IntN(3) == 0 {
			store.tick()
		}
		c := sched.IntN(cfg.clients)
		st := &clients[c]
		switch {
		case st.busy:
			out := store.finish(int(st.id))
			var err error
			if out.Unknown {
				err = rec.Abandon(st.id)
			} else {
				err = rec.Complete(st.id, out)
			}
			if err != nil {
				panic(err) // a bug in this generator, not in the store
			}
			wl.Observe(c, st.in, out)
			st.busy = false
			busy--
		case started < cfg.ops:
			st.in = wl.Next(c)
			st.id = rec.Invoke(c, st.in)
			store.begin(int(st.id), st.in)
			st.busy = true
			busy++
			started++
		}
	}

	hist, err := rec.History()
	if err != nil {
		panic(err)
	}
	return hist
}

// scale returns n, or a tenth of it under go test -short (the per-push CI
// subset from TEST_SPEC section 1).
func scale(n int) int {
	if testing.Short() {
		return max(n/10, 1)
	}
	return n
}

// smallHistory is the shape used for the fake-store tests.
func smallHistory(seed uint64) genConfig {
	return genConfig{seed: seed, clients: 4, keys: 3, ops: 200}
}

// TestCorrectFakeAlwaysPasses is T1.2: a correct store must never be
// flagged, and the checker must never run out of time on it.
func TestCorrectFakeAlwaysPasses(t *testing.T) {
	n := scale(1000)
	unknownOps := 0
	for seed := uint64(1); seed <= uint64(n); seed++ {
		hist := generate(smallHistory(seed), newAtomicStore)
		for _, op := range hist {
			if op.Output.Unknown {
				unknownOps++
			}
		}
		if res := Check(hist, 10*time.Second); res.Verdict != Ok {
			t.Fatalf("seed %d: correct store got verdict %s", seed, res.Verdict)
		}
	}
	if unknownOps == 0 {
		t.Fatal("no unknown outcomes were generated, so that path was not tested")
	}
	t.Logf("%d histories, all Ok, %d unknown-outcome writes among them", n, unknownOps)
}

// brokenFakes lists the five broken stores and what is wrong with each.
var brokenFakes = []struct {
	name     string
	problem  string
	newStore func(*rand.Rand) fakeStore
}{
	{"stale-read", "reads served from a lagging replica", newStaleReadStore},
	{"lost-write", "5% of writes acknowledged but never applied", newLostWriteStore},
	{"double-apply", "5% of writes applied twice", newDoubleApplyStore},
	{"late-effect", "reply sent before the write lands", newLateEffectStore},
	{"stale-condition", "condition checked on the item as it was at request time", newStaleConditionStore},
}

// TestBrokenFakesAreCaught is T1.3: every broken store must be flagged
// Illegal within 100 histories.
//
// With QUORUM_WRITE_RESULTS=1 (make m1-results) it also writes the table to
// results/m1-broken-fakes.md and a visualisation of the first violation for
// each store to out/.
func TestBrokenFakesAreCaught(t *testing.T) {
	const budget = 100
	write := os.Getenv("QUORUM_WRITE_RESULTS") == "1"

	var rows []string
	for _, f := range brokenFakes {
		first, caught, unknown := 0, 0, 0
		var elapsed time.Duration
		for seed := uint64(1); seed <= budget; seed++ {
			res := Check(generate(smallHistory(seed), f.newStore), 10*time.Second)
			elapsed += res.Elapsed
			switch res.Verdict {
			case Illegal:
				caught++
				if first == 0 {
					first = int(seed)
					if write {
						writeViolation(t, f.name, seed, res)
					}
				}
			case Unknown:
				unknown++
			}
		}
		if first == 0 {
			t.Errorf("%s (%s): not caught in %d histories", f.name, f.problem, budget)
		}
		if unknown > 0 {
			t.Errorf("%s: %d inconclusive checks", f.name, unknown)
		}
		rows = append(rows, fmt.Sprintf("| %s | %s | %d | %d of %d | %s |",
			f.name, f.problem, first, caught, budget, (elapsed/budget).Round(time.Microsecond)))
		t.Logf("%-16s first caught at history %3d, caught in %3d of %d", f.name, first, caught, budget)
	}

	if write {
		writeResultsTable(t, rows)
	}
}

func writeViolation(t *testing.T, name string, seed uint64, res Result) {
	t.Helper()
	path := filepath.Join("..", "..", "out", fmt.Sprintf("violation-m1-%s-%d.html", name, seed))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := res.Visualize(path); err != nil {
		t.Fatal(err)
	}
}

func writeResultsTable(t *testing.T, rows []string) {
	t.Helper()
	var b strings.Builder
	b.WriteString("# M1: broken fake stores caught by the checker\n\n")
	fmt.Fprintf(&b, "Code commit: `%s`. Regenerate with `make m1-results`.\n\n", os.Getenv("QUORUM_COMMIT"))
	b.WriteString("Each history: 4 clients, 3 keys (one hot), 200 operations, workload from TEST_SPEC section 4. ")
	b.WriteString("Seeds 1 to 100 per store. A correct store passes 1,000 of 1,000 (T1.2).\n\n")
	b.WriteString("| Store | What is wrong | First history flagged | Histories flagged | Mean check time |\n")
	b.WriteString("|---|---|---|---|---|\n")
	for _, r := range rows {
		b.WriteString(r + "\n")
	}
	path := filepath.Join("..", "..", "results", "m1-broken-fakes.md")
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestCheckerSpeed is T1.5: a 2,000-operation, 8-client, 5-key history
// checks in under 2 seconds.
func TestCheckerSpeed(t *testing.T) {
	hist := generate(genConfig{seed: 7, clients: 8, keys: 5, ops: 2000}, newAtomicStore)
	res := Check(hist, 30*time.Second)
	if res.Verdict != Ok {
		t.Fatalf("verdict = %s, want Ok", res.Verdict)
	}
	if res.Elapsed > 2*time.Second {
		t.Fatalf("check took %s, want under 2s", res.Elapsed)
	}
	t.Logf("%d ops checked in %s", len(hist), res.Elapsed)
}

// TestVisualizationWritten is T1.6: a failing history produces an HTML page.
func TestVisualizationWritten(t *testing.T) {
	var res Result
	for seed := uint64(1); ; seed++ {
		res = Check(generate(smallHistory(seed), newStaleConditionStore), 10*time.Second)
		if res.Verdict == Illegal {
			break
		}
		if seed == 100 {
			t.Fatal("no violation found to visualise")
		}
	}
	path := filepath.Join(t.TempDir(), "violation.html")
	if err := res.Visualize(path); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	page := strings.ToLower(string(data))
	if !strings.Contains(page, "<html") || !strings.Contains(page, "</html>") {
		t.Fatalf("not an HTML page (first 200 bytes: %q)", page[:min(200, len(page))])
	}
}

// TestWorkload checks that the workload is repeatable and that every
// operation kind shows up in roughly its intended share.
func TestWorkload(t *testing.T) {
	gen := func(seed uint64) []Input {
		w := NewWorkload(rand.New(rand.NewPCG(seed, 3)), 5)
		ins := make([]Input, 2000)
		for i := range ins {
			ins[i] = w.Next(i % 4)
		}
		return ins
	}
	a, b := gen(1), gen(1)
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("op %d differs for the same seed: %s vs %s", i, a[i], b[i])
		}
	}

	counts := map[OpKind]int{}
	hot := 0
	for _, in := range a {
		counts[in.Kind]++
		if in.Key == "k0" {
			hot++
		}
	}
	for _, ow := range opWeights {
		want := float64(ow.weight) / 200
		got := float64(counts[ow.kind]) / float64(len(a))
		if got < want*0.6 || got > want*1.4 {
			t.Errorf("%s: share %.3f, want about %.3f", ow.kind, got, want)
		}
	}
	if share := float64(hot) / float64(len(a)); share < 0.45 || share > 0.55 {
		t.Errorf("hot key share %.2f, want about 0.5", share)
	}
}
