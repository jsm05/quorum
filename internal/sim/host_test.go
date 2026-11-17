package sim

import (
	"slices"
	"testing"
	"time"

	"github.com/jsm05/quorum/internal/vfs"
)

// recorder is a test process that logs what happens to it.
type recorder struct {
	env  Env
	log  *[]string
	boot int
}

func (r *recorder) Start(env Env) {
	r.env = env
	*r.log = append(*r.log, "start")
}

func (r *recorder) Receive(from NodeID, payload any) {
	*r.log = append(*r.log, payload.(string))
}

func newRecorderHost(n int) (*World, *Host, []*[]string, []*recorder) {
	w := NewWorld(1)
	logs := make([]*[]string, n)
	procs := make([]*recorder, n)
	for i := range logs {
		logs[i] = &[]string{}
	}
	h := NewHost(w, n, LinkFaults{MinDelay: time.Millisecond, MaxDelay: time.Millisecond}, func(id NodeID) Process {
		r := &recorder{log: logs[id]}
		procs[id] = r
		return r
	})
	h.Start()
	return w, h, logs, procs
}

func TestHostCrashDropsMessagesAndTimers(t *testing.T) {
	w, h, logs, procs := newRecorderHost(2)
	old := procs[1].env
	old.After(10*time.Millisecond, func() { *logs[1] = append(*logs[1], "old timer") })
	h.Crash(1)
	procs[0].env.Send(1, "while down")
	w.RunUntil(20 * time.Millisecond)
	if h.Up(1) {
		t.Fatal("node still up after Crash")
	}

	h.Restart(1, vfs.RestartOptions{})
	procs[0].env.Send(1, "after restart")
	old.Send(0, "from the dead") // the old incarnation's env is useless now
	w.RunUntil(40 * time.Millisecond)

	if want := []string{"start", "start", "after restart"}; !slices.Equal(*logs[1], want) {
		t.Fatalf("node 1 saw %v, want %v", *logs[1], want)
	}
	if len(*logs[0]) != 1 {
		t.Fatalf("node 0 got a message from a dead incarnation: %v", *logs[0])
	}
}

func TestHostCrashPointKillsNode(t *testing.T) {
	_, h, _, procs := newRecorderHost(1)
	h.FS(0).CrashAfter(0)
	if _, err := procs[0].env.FS().Create("x"); err == nil {
		t.Fatal("Create succeeded at an armed crash point")
	}
	if h.Up(0) {
		t.Fatal("node still up after its disk hit a crash point")
	}
}

func TestHostPauseBacklog(t *testing.T) {
	w, h, logs, procs := newRecorderHost(2)
	h.Pause(1)
	procs[0].env.Send(1, "a")
	procs[0].env.Send(1, "b")
	w.RunUntil(50 * time.Millisecond)
	if len(*logs[1]) != 1 {
		t.Fatalf("paused node handled messages: %v", *logs[1])
	}
	h.Resume(1)
	w.RunUntil(60 * time.Millisecond)
	if want := []string{"start", "a", "b"}; !slices.Equal(*logs[1], want) {
		t.Fatalf("after resume %v, want %v", *logs[1], want)
	}
}

func TestHostDriftScalesTimers(t *testing.T) {
	w, h, _, procs := newRecorderHost(1)
	h.SetDrift(0, 1.5)
	var firedAt time.Duration
	procs[0].env.After(100*time.Millisecond, func() { firedAt = w.Now() })
	w.RunUntil(time.Second)
	if firedAt != 150*time.Millisecond {
		t.Fatalf("timer fired at %s, want 150ms", firedAt)
	}
}
