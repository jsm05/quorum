package raftsim

import (
	"testing"
	"time"

	"github.com/jsm05/quorum/internal/check"
	"github.com/jsm05/quorum/internal/raft"
	"github.com/jsm05/quorum/internal/sim"
	"github.com/jsm05/quorum/internal/vfs"
)

// scale returns n, or a tenth of it under -short or -race. The full counts
// run in plain go test and in the milestone runs with quorum-sim.
func scale(n int) int {
	if testing.Short() || raceEnabled {
		return max(n/10, 1)
	}
	return n
}

func electionConfig(seed uint64, servers int) Config {
	cfg := DefaultConfig()
	cfg.Seed = seed
	cfg.Servers = servers
	return cfg
}

func quietConfig(seed uint64, servers int, end time.Duration) Config {
	cfg := DefaultConfig()
	cfg.Seed = seed
	cfg.Servers = servers
	cfg.Profile = sim.Profiles["none"]
	cfg.FaultTime = 0
	cfg.QuiesceTime = end
	return cfg
}

// T3.9: from a clean start, 3 and 5 nodes elect a leader within twice the
// maximum election timeout (2 x 590 ms).
func TestCleanStartElectsQuickly(t *testing.T) {
	for _, n := range []int{3, 5} {
		for seed := uint64(1); seed <= 20; seed++ {
			r := Execute(quietConfig(seed, n, 3*time.Second))
			if r.Verdict != check.Ok {
				t.Fatalf("n=%d seed %d: %s %s", n, seed, r.Verdict, r.Violation)
			}
			if r.FirstLeaderMS < 0 || r.FirstLeaderMS > 1180 {
				t.Fatalf("n=%d seed %d: first leader at %d ms, want within 1180 ms", n, seed, r.FirstLeaderMS)
			}
		}
	}
}

// T3.10 and T3.11: seeds of the election profile, alternating 3 and 5
// nodes. No two leaders in a term, no node voting twice in a term, no term
// going backwards, and a stable leader within 5 s of the final heal.
func TestElectionProfile(t *testing.T) {
	n := scale(1000)
	changes := 0
	for seed := uint64(1); seed <= uint64(n); seed++ {
		servers := 3 + 2*int(seed%2)
		r := Execute(electionConfig(seed, servers))
		if r.Verdict != check.Ok {
			t.Fatalf("seed %d (%d nodes): %s: %s", seed, servers, r.Verdict, r.Violation)
		}
		if !r.Healed {
			t.Fatalf("seed %d: not healed at the end", seed)
		}
		changes += r.LeaderChanges
	}
	t.Logf("%d seeds Ok, %d leader changes in total", n, changes)
}

// Same seed, same run.
func TestRaftDeterminism(t *testing.T) {
	for seed := uint64(1); seed <= 20; seed++ {
		a := Execute(electionConfig(seed, 5))
		b := Execute(electionConfig(seed, 5))
		if a.TraceHash != b.TraceHash || a.Verdict != b.Verdict {
			t.Fatalf("seed %d: %s/%s vs %s/%s", seed, a.TraceHash, a.Verdict, b.TraceHash, b.Verdict)
		}
	}
}

// T3.12: a follower isolated for 30 virtual seconds rejoins without changing
// the leader or the term (PreVote at work in the full stack).
func TestIsolatedFollowerRejoinsQuietly(t *testing.T) {
	for seed := uint64(1); seed <= 20; seed++ {
		var leader, follower raft.ID
		var term uint64
		cfg := quietConfig(seed, 3, 40*time.Second)
		cfg.Script = func(r *Run) {
			r.World.At(3*time.Second, "script", 0, 0, func() {
				leader = r.Leader()
				if leader == raft.None {
					t.Fatalf("seed %d: no leader at 3s", seed)
				}
				term = r.Node(leader).Status().Term
				follower = (leader + 1) % 3
				var rest []sim.NodeID
				for _, id := range []sim.NodeID{0, 1, 2} {
					if id != sim.NodeID(follower) {
						rest = append(rest, id)
					}
				}
				r.Host.Network().Partition([]sim.NodeID{sim.NodeID(follower)}, rest)
			})
			r.World.At(33*time.Second, "script", 0, 0, func() { r.Host.Network().Heal() })
		}
		res := Execute(cfg)
		if res.Verdict != check.Ok {
			t.Fatalf("seed %d: %s %s", seed, res.Verdict, res.Violation)
		}
		for id, st := range res.Final {
			if st.Term != term || st.Lead != leader {
				t.Fatalf("seed %d: node %d ends with term %d lead %d, want term %d lead %d", seed, id, st.Term, st.Lead, term, leader)
			}
		}
	}
}

// T3.13: term and vote survive a crash of every node.
func TestTermAndVoteSurviveRestart(t *testing.T) {
	for seed := uint64(1); seed <= 20; seed++ {
		var before [3]raft.Status
		cfg := quietConfig(seed, 3, 8*time.Second)
		cfg.Script = func(r *Run) {
			r.World.At(5*time.Second, "script", 0, 0, func() {
				for id := 0; id < 3; id++ {
					before[id] = r.Node(raft.ID(id)).Status()
					r.Host.Crash(sim.NodeID(id))
				}
			})
			r.World.At(6*time.Second, "script", 0, 0, func() {
				for id := 0; id < 3; id++ {
					r.Host.Restart(sim.NodeID(id), vfs.RestartOptions{})
					after := r.Node(raft.ID(id)).Status()
					if after.Term != before[id].Term || after.Vote != before[id].Vote {
						t.Fatalf("seed %d node %d: term/vote %d/%d after restart, %d/%d before",
							seed, id, after.Term, after.Vote, before[id].Term, before[id].Vote)
					}
				}
			})
		}
		if res := Execute(cfg); res.Verdict != check.Ok {
			t.Fatalf("seed %d: %s %s", seed, res.Verdict, res.Violation)
		}
	}
}

// T3.14: under faults, no node ever sends a message whose term or vote is
// not durable yet. Also with a slow disk, so PersistDone is a real event.
func TestNothingSentBeforeItIsDurable(t *testing.T) {
	for seed := uint64(1); seed <= uint64(scale(200)); seed++ {
		cfg := electionConfig(seed, 3+2*int(seed%2))
		cfg.CheckPersistOrder = true
		if seed%3 == 0 {
			cfg.Node.DiskLatency = 2 * time.Millisecond
		}
		if r := Execute(cfg); r.Verdict != check.Ok {
			t.Fatalf("seed %d: %s %s", seed, r.Verdict, r.Violation)
		}
	}
}
