package chaos

import (
	"context"
	"flag"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jsm05/quorum/client"
	"github.com/jsm05/quorum/internal/check"
	"github.com/jsm05/quorum/internal/raft"
)

var bin string // quorumd, built once by TestMain unless -short

func TestMain(m *testing.M) {
	flag.Parse()
	if !testing.Short() {
		dir, err := os.MkdirTemp("", "chaos-test-bin")
		if err != nil {
			panic(err)
		}
		if bin, err = Build(dir, false); err != nil {
			panic(err)
		}
		code := m.Run()
		os.RemoveAll(dir)
		os.Exit(code)
	}
	os.Exit(m.Run())
}

func needBinary(t *testing.T) {
	if testing.Short() {
		t.Skip("real processes: not in -short")
	}
}

// One short run end to end: faults, workload, convergence, Porcupine.
func TestChaosSmoke(t *testing.T) {
	needBinary(t)
	res := Run(Config{Bin: bin, Dir: t.TempDir(), Nodes: 3, Seed: 1, Duration: 15 * time.Second, Quiet: 5 * time.Second})
	t.Logf("%+v", res)
	if res.Verdict != "Ok" || res.Definite < 1000 {
		t.Fatalf("verdict %s (%s), %d definite ops", res.Verdict, res.Violation, res.Definite)
	}
}

// T12.7: a failing run leaves logs, data, history, visualisation, fault
// schedule and result in its directory.
func TestFailedRunKeepsArtifacts(t *testing.T) {
	needBinary(t)
	dir := filepath.Join(t.TempDir(), "run")
	res := Run(Config{Bin: bin, Dir: dir, Nodes: 3, Seed: 2, Duration: 8 * time.Second, Quiet: 3 * time.Second, forceFail: true})
	if res.Artifacts != dir {
		t.Fatalf("artifacts at %q, want %q", res.Artifacts, dir)
	}
	for _, f := range []string{"node1.log", "node2.log", "node3.log", "node1", "history.json", "visualization.html", "schedule.txt", "result.json"} {
		if _, err := os.Stat(filepath.Join(dir, f)); err != nil {
			t.Fatalf("missing %s: %v", f, err)
		}
	}
	// A passing run cleans up after itself.
	dir2 := filepath.Join(t.TempDir(), "run2")
	if res := Run(Config{Bin: bin, Dir: dir2, Nodes: 3, Seed: 3, Duration: 5 * time.Second, Quiet: 2 * time.Second, NoFaults: true}); res.Verdict != "Ok" {
		t.Fatalf("clean run: %+v", res)
	}
	if _, err := os.Stat(dir2); !os.IsNotExist(err) {
		t.Fatalf("passing run left %s behind", dir2)
	}
}

// writer keeps writing through one session until stop is closed and
// returns how many writes succeeded.
func writer(cl *client.Client, stop chan struct{}) chan int {
	out := make(chan int, 1)
	go func() {
		n := 0
		var s *client.Session
		for {
			select {
			case <-stop:
				out <- n
				return
			default:
			}
			if s == nil {
				var err error
				if s, err = cl.NewSession(context.Background()); err != nil {
					continue
				}
			}
			if _, err := s.Update(context.Background(), "k", client.Update{Add: map[string]client.AttrValue{"v": client.N(1)}}, nil); err != nil {
				s = nil
				continue
			}
			n++
		}
	}()
	return out
}

// T12.5: kill a node within 100 ms of starting it, 20 times; afterwards it
// still comes up and catches up with the others.
func TestRestartStorm(t *testing.T) {
	needBinary(t)
	c, err := newCluster(bin, t.TempDir(), 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.close()
	for _, id := range c.ids {
		c.start(id)
	}
	lead, err := c.waitLeader(10 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	victim := raft.ID(1)
	if victim == lead {
		victim = 2
	}
	stop := make(chan struct{})
	done := writer(c.cl, stop)
	for i := 0; i < 20; i++ {
		c.kill(victim)
		if err := c.start(victim); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Duration(i*5) * time.Millisecond) // 0 to 95 ms
	}
	time.Sleep(time.Second)
	close(stop)
	if n := <-done; n == 0 {
		t.Fatal("no writes succeeded during the storm")
	}
	if err := c.converged(20 * time.Second); err != nil {
		t.Fatal(err)
	}
}

// T12.6: SIGSTOP the leader for 5 s, then SIGCONT. A new leader takes
// over, the old one steps down when it wakes, and no read is stale
// (Porcupine over the history of reads and writes around it).
func TestPausedLeaderStepsDown(t *testing.T) {
	needBinary(t)
	if !canPause {
		t.Skip("needs SIGSTOP")
	}
	c, err := newCluster(bin, t.TempDir(), 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.close()
	for _, id := range c.ids {
		c.start(id)
	}
	lead, err := c.waitLeader(10 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var addrs []string
	for _, id := range c.ids {
		addrs = append(addrs, c.api[id])
	}
	rec := check.NewRecorder()
	stop := make(chan struct{})
	finished := make(chan struct{})
	go func() { // a writer and readers through the spread client, so the paused node gets asked
		defer close(finished)
		cl := client.New(addrs, client.Options{Spread: true, Deadline: 10 * time.Second})
		var s *client.Session
		val := int64(0)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if s == nil {
				ns, err := cl.NewSession(context.Background())
				if err != nil {
					continue
				}
				s = ns
			}
			if i%2 == 0 {
				val++
				in := check.Input{Kind: check.OpPut, Key: "k", Value: val}
				id := rec.Invoke(0, in)
				if err := s.Put(context.Background(), "k", client.Item{"v": client.N(val)}, nil); err != nil {
					rec.Abandon(id)
					s = nil
				} else {
					rec.Complete(id, check.Output{OK: true})
				}
				continue
			}
			for r := 1; r <= 3; r++ {
				in := check.Input{Kind: check.OpGet, Key: "k"}
				id := rec.Invoke(r, in)
				it, found, err := cl.Get(context.Background(), "k")
				if err != nil {
					rec.Abandon(id)
					continue
				}
				out := check.Output{Found: found}
				if found {
					v, _ := it["v"].ToKV()
					out.Value = v.N
				}
				rec.Complete(id, out)
			}
		}
	}()
	time.Sleep(time.Second)
	if err := c.pause(lead); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Second)
	newLead := raft.None
	for _, id := range c.ids {
		if id != lead {
			if st, err := c.status(id); err == nil && st.Leader >= 0 && raft.ID(st.Leader) != lead {
				newLead = raft.ID(st.Leader)
			}
		}
	}
	c.resume(lead)
	time.Sleep(2 * time.Second)
	close(stop)
	<-finished
	if newLead == raft.None {
		t.Fatalf("no new leader while %d was paused", lead)
	}
	st, err := c.status(lead)
	if err != nil {
		t.Fatal(err)
	}
	if st.Role == "Leader" {
		t.Fatalf("node %d still leads after waking up (term %d)", lead, st.Term)
	}
	hist, _ := rec.History()
	if res := check.Check(hist, time.Minute); res.Verdict != check.Ok {
		t.Fatalf("history of %d operations: %s", len(hist), res.Verdict)
	}
	t.Logf("leader %d paused 5 s, %d took over, %d operations linearizable", lead, newLead, len(hist))
}
