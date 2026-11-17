package raftsim

import (
	"sort"
	"testing"
	"time"

	"github.com/jsm05/quorum/internal/check"
	"github.com/jsm05/quorum/internal/sim"
	"github.com/jsm05/quorum/internal/vfs"
)

// T6.3: over 10 virtual minutes of client writes, no node's log ever holds
// more than threshold + trailing + one batch of entries.
func TestLogStaysBounded(t *testing.T) {
	cfg := kvConfig(1, 3)
	cfg.Profile = sim.Profiles["none"]
	cfg.FaultTime = 0
	cfg.QuiesceTime = 10 * time.Minute
	res := Execute(cfg)
	if res.Verdict != check.Ok {
		t.Fatalf("%s: %s", res.Verdict, res.Violation)
	}
	bound := cfg.Node.SnapshotThreshold + cfg.Node.TrailingEntries + 256
	if res.MaxLogLen > bound {
		t.Fatalf("log reached %d entries, bound %d", res.MaxLogLen, bound)
	}
	if res.Snapshots == 0 {
		t.Fatal("no snapshots in 10 minutes")
	}
	t.Logf("%d entries committed, %d snapshots, longest log %d (bound %d)", res.Committed, res.Snapshots, res.MaxLogLen, bound)
}

// T6.4, T6.6, T6.11: snapshot-heavy runs. Snapshots are taken, sent in
// 256-byte chunks over a network that drops and duplicates, installed
// through leader changes and restored after crashes, and every restored
// state matches the replayed log (INV-11).
func TestSnapshotHeavy(t *testing.T) {
	n := scale(200)
	var snaps, installs []int
	for seed := uint64(1); seed <= uint64(n); seed++ {
		cfg := kvConfig(seed, 3+2*int(seed%2))
		SnapshotHeavy(&cfg)
		r := Execute(cfg)
		if r.Verdict != check.Ok {
			t.Fatalf("seed %d: %s: %s", seed, r.Verdict, r.Violation)
		}
		snaps = append(snaps, r.Snapshots)
		installs = append(installs, r.Installs)
	}
	sort.Ints(snaps)
	sort.Ints(installs)
	if m := snaps[len(snaps)/2]; m < 5 {
		t.Errorf("median %d snapshots per run, want at least 5", m)
	}
	if m := installs[len(installs)/2]; m < 1 {
		t.Errorf("median %d InstallSnapshot per run, want at least 1", m)
	}
	t.Logf("%d seeds Ok; median %d snapshots and %d installs per run", n, snaps[len(snaps)/2], installs[len(installs)/2])
}

// T6.5: a follower that fell behind is brought back by a snapshot; crash it
// at each of its next 24 disk operations from the moment it rejoins, so
// crashes land inside the snapshot write and the WAL rewrite. Every restart
// gives the old state or the new one, never a mix.
func TestCrashDuringSnapshotInstall(t *testing.T) {
	for k := 0; k < 24; k++ {
		cfg := kvConfig(uint64(k+1), 3)
		SnapshotHeavy(&cfg)
		cfg.Profile = sim.Profiles["none"]
		cfg.FaultTime = 30 * time.Second
		cfg.QuiesceTime = 20 * time.Second
		cfg.Script = func(r *Run) {
			var f sim.NodeID
			r.World.At(3*time.Second, "script", 0, 0, func() {
				f = sim.NodeID((r.Leader() + 1) % 3)
				r.Host.Network().Partition([]sim.NodeID{f}, others(f))
			})
			r.World.At(15*time.Second, "script", 0, 0, func() {
				r.Host.FS(f).CrashAfter(k)
				r.Host.Network().Heal()
			})
			r.World.At(20*time.Second, "script", 0, 0, func() {
				r.Host.Restart(f, vfs.RestartOptions{Tear: k%2 == 1})
			})
		}
		res := Execute(cfg)
		if res.Verdict != check.Ok {
			t.Fatalf("crash after %d disk ops: %s: %s", k, res.Verdict, res.Violation)
		}
		if res.Installs == 0 {
			t.Fatalf("crash after %d disk ops: no snapshot was installed", k)
		}
	}
}

func others(f sim.NodeID) []sim.NodeID {
	var out []sim.NodeID
	for id := sim.NodeID(0); id < 3; id++ {
		if id != f {
			out = append(out, id)
		}
	}
	return out
}
