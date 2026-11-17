package sim_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/jsm05/quorum/internal/check"
	"github.com/jsm05/quorum/internal/sim"
	"github.com/jsm05/quorum/internal/sim/toy"
)

// scale returns n, or a fifth of it under -short.
func scale(n int) int {
	if testing.Short() {
		return max(n/5, 1)
	}
	return n
}

// testConfig is a shorter run than the default (20 s of faults instead of
// 60) so the test suite stays fast. The shape is otherwise the same.
func testConfig(seed uint64, system string, servers int, profile string) sim.Config {
	cfg := sim.DefaultConfig()
	cfg.Seed = seed
	cfg.Servers = servers
	cfg.Profile = sim.Profiles[profile]
	cfg.FaultTime = 20 * time.Second
	cfg.QuiesceTime = 6 * time.Second
	cfg.NewProcess = toy.Systems[system]
	return cfg
}

// TestDeterminism is T2.1: running a seed twice gives the same run, event
// for event.
func TestDeterminism(t *testing.T) {
	for seed := uint64(1); seed <= uint64(scale(100)); seed++ {
		a := sim.Run(testConfig(seed, "toy-pb", 3, "mixed"))
		b := sim.Run(testConfig(seed, "toy-pb", 3, "mixed"))
		if a.TraceHash != b.TraceHash || a.Verdict != b.Verdict || a.OpsTotal != b.OpsTotal || a.Events != b.Events {
			t.Fatalf("seed %d differs between runs: %s/%s/%d vs %s/%s/%d",
				seed, a.TraceHash, a.Verdict, a.OpsTotal, b.TraceHash, b.Verdict, b.OpsTotal)
		}
	}
}

// TestSeedsDiffer is T2.2: different seeds give different runs.
func TestSeedsDiffer(t *testing.T) {
	seen := map[string]uint64{}
	for seed := uint64(1); seed <= uint64(scale(100)); seed++ {
		r := sim.Run(testConfig(seed, "toy-pb", 3, "mixed"))
		if prev, ok := seen[r.TraceHash]; ok {
			t.Fatalf("seeds %d and %d have the same trace hash %s", prev, seed, r.TraceHash)
		}
		seen[r.TraceHash] = seed
	}
}

// TestPrimaryBackupCaught is T2.7: the broken store is flagged within 50
// seeds, and replaying the failing seed gives the identical run and verdict.
func TestPrimaryBackupCaught(t *testing.T) {
	var found *sim.Result
	for seed := uint64(1); seed <= 50; seed++ {
		r := sim.Run(testConfig(seed, "toy-pb", 3, "mixed"))
		if r.Verdict == check.Unknown {
			t.Fatalf("seed %d: checker ran out of time", seed)
		}
		if r.Verdict == check.Illegal {
			found = &r
			break
		}
	}
	if found == nil {
		t.Fatal("primary-backup store not caught in 50 seeds")
	}
	replay := sim.Run(testConfig(found.Seed, "toy-pb", 3, "mixed"))
	if replay.TraceHash != found.TraceHash || replay.Verdict != check.Illegal {
		t.Fatalf("replay of seed %d: hash %s verdict %s, want %s Illegal",
			found.Seed, replay.TraceHash, replay.Verdict, found.TraceHash)
	}
	t.Logf("caught at seed %d (hash %s), replay identical", found.Seed, found.TraceHash)
}

// TestSingleNodeCorrect is T2.8: the correct one-server store passes every
// seed under network faults, pauses and clock drift.
func TestSingleNodeCorrect(t *testing.T) {
	n := scale(200)
	definite, unknown := 0, 0
	for seed := uint64(1); seed <= uint64(n); seed++ {
		r := sim.Run(testConfig(seed, "toy-single", 1, "net"))
		if r.Verdict != check.Ok {
			t.Fatalf("seed %d: verdict %s", seed, r.Verdict)
		}
		if !r.Healed {
			t.Fatalf("seed %d: not healed at the end", seed)
		}
		definite += r.Definite
		unknown += r.Unknown
	}
	if unknown == 0 {
		t.Error("no unknown outcomes: retries and deadlines were not exercised")
	}
	t.Logf("%d seeds Ok: %d definite and %d unknown-outcome operations", n, definite, unknown)
}

// fsChurn is a test process that keeps its disk busy (create, write, sync,
// rename, sync dir) so crash points, torn tails and lost directory entries
// all actually happen. It ignores clients.
type fsChurn struct {
	env sim.Env
	i   int
}

func newFSChurn(sim.NodeID) sim.Process { return &fsChurn{} }

func (f *fsChurn) Start(env sim.Env) {
	f.env = env
	if err := env.FS().MkdirAll("data"); err != nil {
		return
	}
	f.loop()
}

func (f *fsChurn) Receive(sim.NodeID, any) {}

func (f *fsChurn) loop() {
	fs := f.env.FS()
	f.i++
	name := fmt.Sprintf("data/f%d", f.i%8)
	h, err := fs.Create(name)
	if err != nil {
		return // the disk crashed under us; the node is dead
	}
	if _, err := h.Write([]byte("some bytes to tear")); err != nil {
		return
	}
	if f.i%2 == 0 {
		if err := h.Sync(); err != nil {
			return
		}
	}
	if _, err := h.Write([]byte(" and an unsynced tail")); err != nil {
		return
	}
	if f.i%3 == 0 {
		if err := fs.Rename(name, fmt.Sprintf("data/g%d", f.i%5)); err != nil {
			return
		}
	}
	if f.i%4 == 0 {
		if err := fs.SyncDir("data"); err != nil {
			return
		}
	}
	f.env.After(20*time.Millisecond, f.loop)
}

// TestNemesisCoverage is T2.9: across 100 seeds every fault in the catalog
// happens, crashes really lose directory entries and tear files, and every
// schedule ends with everything healed.
func TestNemesisCoverage(t *testing.T) {
	var counts = map[string]int{}
	lostDir, torn := 0, 0
	for seed := uint64(1); seed <= uint64(scale(100)); seed++ {
		cfg := testConfig(seed, "toy-pb", 5, "mixed")
		cfg.NewProcess = newFSChurn
		cfg.Clients = 0
		r := sim.Run(cfg)
		if !r.Healed {
			t.Fatalf("seed %d: schedule did not end healed", seed)
		}
		for f, n := range r.Faults {
			counts[f] += n
		}
		lostDir += r.LostDir
		torn += r.TornFiles
	}
	for f := 1; f <= 12; f++ {
		name := fmt.Sprintf("F%d", f)
		if counts[name] == 0 {
			t.Errorf("%s never happened", name)
		}
	}
	if lostDir == 0 {
		t.Error("no crash ever lost a directory entry")
	}
	if torn == 0 {
		t.Error("no crash ever tore a file")
	}
	t.Logf("fault counts %v, lost dir entries %d, torn files %d", counts, lostDir, torn)
}
