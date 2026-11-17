package raftsim

import (
	"math/rand/v2"
	"sort"
	"testing"
	"time"

	"github.com/jsm05/quorum/internal/check"
	"github.com/jsm05/quorum/internal/kv"
	"github.com/jsm05/quorum/internal/sim"
	"github.com/jsm05/quorum/internal/vfs"
)

func vfsOpts() vfs.RestartOptions { return vfs.RestartOptions{} }

func kvConfig(seed uint64, servers int) Config {
	cfg := KVConfig()
	cfg.Seed = seed
	cfg.Servers = servers
	return cfg
}

// T5.6: the real state machine and the checker's model, two independent
// implementations, give the same output for random single-client sequences.
func TestMemSMMatchesModel(t *testing.T) {
	for seq := uint64(1); seq <= 200; seq++ {
		rng := rand.New(rand.NewPCG(seq, 9))
		wl := check.NewWorkload(rng, 3)
		sm := kv.NewMemSM(10)
		sm.Apply(1, kv.Encode(kv.Command{Kind: kv.CmdRegister}))
		model := map[string]check.Item{}
		for i := 1; i <= 300; i++ {
			in := wl.Next(0)
			got := fromResult(in, sm.Apply(uint64(i+1), kv.Encode(toCommand(in, 1, uint64(i)))))
			want, next := check.Apply(model[in.Key], in)
			model[in.Key] = next
			if !sameOutput(in, got, want) {
				t.Fatalf("sequence %d op %d %s: store says %s, model says %s", seq, i, in, check.Describe(in, got), check.Describe(in, want))
			}
			wl.Observe(0, in, got)
		}
	}
}

// T5.7, T5.9, T5.13: seeds of the mixed profile with 8 clients. Porcupine
// and the log witness both pass, no write takes effect twice, and the runs
// are not vacuous.
func TestKVUnderFaults(t *testing.T) {
	n := scale(1000)
	var definite []int
	kinds := map[string]int{}
	condOK, condFailed, total := 0, 0, 0
	for seed := uint64(1); seed <= uint64(n); seed++ {
		r := Execute(kvConfig(seed, 3+2*int(seed%2)))
		if r.Verdict != check.Ok {
			t.Fatalf("seed %d (%d nodes): %s: %s", seed, r.Nodes, r.Verdict, r.Violation)
		}
		definite = append(definite, r.Definite)
		for k, v := range r.ByKind {
			kinds[k] += v
			total += v
		}
		condOK += r.CondOK
		condFailed += r.CondFailed
	}
	sort.Ints(definite)
	median := definite[len(definite)/2]
	if median < 500 {
		t.Errorf("median definite operations per run %d, want at least 500", median)
	}
	for _, k := range []string{"get", "put", "putIfAbsent", "cas", "debit", "credit", "delete", "deleteIfExists"} {
		share := float64(kinds[k]) / float64(total)
		if k != "delete" && k != "deleteIfExists" && share < 0.03 {
			t.Errorf("%s is %.1f%% of completions, want at least 3%%", k, 100*share)
		}
		if kinds[k] == 0 {
			t.Errorf("%s never completed", k)
		}
	}
	if ok := float64(condOK) / float64(condOK+condFailed); ok < 0.2 || ok > 0.8 {
		t.Errorf("conditional writes succeeded %.0f%% of the time, want between 20%% and 80%%", 100*ok)
	}
	t.Logf("%d seeds Ok; median %d definite ops per run; conditional writes %d ok / %d failed", n, median, condOK, condFailed)
}

// scripted runs one client through a fixed list of operations on a quiet
// 3-node cluster, with an optional script for the world.
func scripted(ops []check.Input, script func(r *Run)) Result {
	cfg := kvConfig(1, 3)
	cfg.Profile = sim.Profiles["none"]
	cfg.FaultTime = 0
	cfg.QuiesceTime = 30 * time.Second
	cfg.Clients = 1
	cfg.ClientScript = [][]check.Input{ops}
	cfg.Script = script
	return Execute(cfg)
}

func dropFirst(r *Run, match func(from, to sim.NodeID, p any) bool) {
	dropped := false
	r.Host.Network().Filter = func(from, to sim.NodeID, p any) bool {
		if !dropped && match(from, to, p) {
			dropped = true
			return false
		}
		return true
	}
}

func isWriteReply(p any) bool {
	rep, ok := p.(KVReply)
	return ok && !rep.NotLeader && !rep.Lost && rep.Result.Status != 0 && rep.Result.Session == 0
}

// T5.10(a) and (d): the reply to a successful conditional insert is lost.
// The client retries the same (session, seq) and gets the original answer,
// "ok", not a false "condition failed" for its own write.
func TestRetryAfterLostReply(t *testing.T) {
	ins := []check.Input{{Kind: check.OpPutIfAbsent, Key: "k0", Value: 7}, {Kind: check.OpGet, Key: "k0"}}
	res := scripted(ins, func(r *Run) {
		dropFirst(r, func(from, to sim.NodeID, p any) bool { return to >= sim.ClientBase && isWriteReply(p) })
	})
	if res.Verdict != check.Ok {
		t.Fatalf("%s: %s", res.Verdict, res.Violation)
	}
	h := res.History()
	if len(h) != 2 || !h[0].Output.OK || !h[1].Output.Found || h[1].Output.Value != 7 {
		t.Fatalf("history %+v, want putIfAbsent ok then get 7", h)
	}
}

// T5.10(b): the leader crashes as the request reaches it. The client
// retries elsewhere; the write is applied once.
func TestRetryAfterLeaderCrash(t *testing.T) {
	ins := []check.Input{{Kind: check.OpCredit, Key: "k0", Value: 5}, {Kind: check.OpGet, Key: "k0"}}
	res := scripted(ins, func(r *Run) {
		crashed := false
		r.Host.Network().Filter = func(from, to sim.NodeID, p any) bool {
			if req, ok := p.(KVRequest); ok && !crashed && req.Cmd.Kind == kv.CmdUpdate {
				if l := r.Leader(); l != -1 {
					crashed = true
					r.Host.Crash(sim.NodeID(l))
					r.World.After(3*time.Second, "script", 0, 0, func() { r.Host.Restart(sim.NodeID(l), vfsOpts()) })
				}
			}
			return true
		}
	})
	if res.Verdict != check.Ok {
		t.Fatalf("%s: %s", res.Verdict, res.Violation)
	}
	h := res.History()
	if len(h) != 2 || h[1].Output.Value != 5 {
		t.Fatalf("history %+v, want credit then get 5 (applied once)", h)
	}
}

// T5.10(c): every message is delivered twice, so the leader proposes each
// command twice. Deduplication keeps every write to one effect.
func TestDuplicatedRequests(t *testing.T) {
	var ins []check.Input
	for i := 0; i < 20; i++ {
		ins = append(ins, check.Input{Kind: check.OpCredit, Key: "k0", Value: 1})
	}
	ins = append(ins, check.Input{Kind: check.OpGet, Key: "k0"})
	res := scripted(ins, func(r *Run) {
		// After the nemesis's heal-all at time 0, which resets link faults.
		r.World.After(time.Millisecond, "script", 0, 0, func() {
			f := r.Host.Network().Faults()
			f.Dup = 1
			r.Host.Network().SetFaults(f)
		})
	})
	if res.Verdict != check.Ok {
		t.Fatalf("%s: %s", res.Verdict, res.Violation)
	}
	h := res.History()
	if last := h[len(h)-1]; last.Output.Value != 20 {
		t.Fatalf("balance %d after 20 credits of 1, want 20", last.Output.Value)
	}
	if res.Committed < 40 {
		t.Fatalf("only %d entries committed; the duplicates did not reach the log", res.Committed)
	}
}

// T5.11: a follower answers NotLeader with a hint, and the client follows it.
func TestClientFollowsLeaderHint(t *testing.T) {
	for seed := uint64(1); seed <= 10; seed++ {
		cfg := kvConfig(seed, 5)
		cfg.Profile = sim.Profiles["none"]
		cfg.FaultTime = 0
		cfg.QuiesceTime = 20 * time.Second
		var hints int
		cfg.Script = func(r *Run) {
			r.World.At(19*time.Second, "script", 0, 0, func() { hints = r.kv.hintsFollowed })
		}
		res := Execute(cfg)
		if res.Verdict != check.Ok {
			t.Fatalf("seed %d: %s %s", seed, res.Verdict, res.Violation)
		}
		if hints > 0 {
			return
		}
	}
	t.Fatal("no client ever followed a leader hint in 10 seeds")
}

// T5.12: if every reply is lost past the deadline, the operation is recorded
// as unknown and the client opens a new session.
func TestDeadlineGivesUnknownAndNewSession(t *testing.T) {
	ins := []check.Input{{Kind: check.OpPut, Key: "k0", Value: 1}, {Kind: check.OpGet, Key: "k0"}}
	res := scripted(ins, func(r *Run) {
		r.Host.Network().Filter = func(from, to sim.NodeID, p any) bool {
			return !(to >= sim.ClientBase && r.World.Now() < 12*time.Second && isWriteReply(p))
		}
	})
	if res.Verdict != check.Ok {
		t.Fatalf("%s: %s", res.Verdict, res.Violation)
	}
	h := res.History()
	if len(h) != 2 || !h[0].Output.Unknown {
		t.Fatalf("history %+v, want the put unknown", h)
	}
	if res.Sessions != 2 {
		t.Fatalf("%d sessions opened, want 2 (the first is dropped after the deadline)", res.Sessions)
	}
}

// T6.10: reads add nothing to the log. After one write, 60 reads leave the
// committed log where it was.
func TestReadsDoNotGrowTheLog(t *testing.T) {
	ins := []check.Input{{Kind: check.OpPut, Key: "k0", Value: 3}}
	for i := 0; i < 60; i++ {
		ins = append(ins, check.Input{Kind: check.OpGet, Key: "k0"})
	}
	res := scripted(ins, nil)
	if res.Verdict != check.Ok {
		t.Fatalf("%s: %s", res.Verdict, res.Violation)
	}
	if res.Definite != 61 {
		t.Fatalf("%d definite operations, want 61", res.Definite)
	}
	// One no-op, one session registration, one put.
	if res.Committed > 3 {
		t.Fatalf("%d entries committed for 1 write and 60 reads, want 3", res.Committed)
	}
}
