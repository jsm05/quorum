package raftsim

import (
	"testing"

	"github.com/jsm05/quorum/internal/check"
)

// fullStack is the headline run for seed s with the LSM under every node.
func fullStack(s uint64) Config {
	cfg := HeadlineConfig(s)
	FullStack(&cfg)
	return cfg
}

// The full stack on headline seeds: Porcupine, the log witness and every
// invariant pass, and the engines really flush and compact. INV-11 runs on
// every restart, so each recovered engine is checked against the log.
func TestFullStackHeadlineSeeds(t *testing.T) {
	n := scale(300)
	flushes, compactions, restores := 0, 0, 0
	for seed := uint64(1); seed <= uint64(n); seed++ {
		r := Execute(fullStack(seed))
		if r.Verdict != check.Ok {
			t.Fatalf("seed %d (%s, %d nodes): %s: %s", seed, r.Profile, r.Nodes, r.Verdict, r.Violation)
		}
		flushes += r.LSMFlushes
		compactions += r.LSMCompactions
		restores += r.Restores
	}
	t.Logf("%d seeds: at least %d flushes and %d compactions; %d state machine restores checked by INV-11", n, flushes, compactions, restores)
	if flushes < n || compactions < n {
		t.Fatalf("engines barely worked: %d flushes, %d compactions in %d seeds", flushes, compactions, n)
	}
}

// T10.6: INV-12 (the log always reaches back to what the state machine
// has) under snapshot-heavy with 4 KiB memtables: checkpoints every 50
// entries, the log cut right behind them, InstallSnapshot all the time.
func TestFullStackSnapshotHeavy(t *testing.T) {
	n := scale(300)
	installs := 0
	for seed := uint64(1); seed <= uint64(n); seed++ {
		cfg := kvRunFull(seed)
		SnapshotHeavy(&cfg)
		r := Execute(cfg)
		if r.Verdict != check.Ok {
			t.Fatalf("seed %d: %s: %s", seed, r.Verdict, r.Violation)
		}
		installs += r.Installs
	}
	t.Logf("%d seeds: %d snapshot installs", n, installs)
	if installs < n/4 {
		t.Fatalf("only %d snapshot installs", installs)
	}
}

func kvRunFull(seed uint64) Config {
	cfg := KVConfig()
	cfg.Seed = seed
	cfg.Servers = 3 + 2*int(seed%2)
	FullStack(&cfg)
	return cfg
}
