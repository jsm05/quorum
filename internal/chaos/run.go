package chaos

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jsm05/quorum/client"
	"github.com/jsm05/quorum/internal/check"
	"github.com/jsm05/quorum/internal/harness"
	"github.com/jsm05/quorum/internal/raft"
)

// Config is one real-process run.
type Config struct {
	Bin      string        // quorumd binary
	Dir      string        // the run's directory: data, logs, artifacts
	Nodes    int           // 3 or 5
	Seed     uint64        // nemesis and workload randomness
	Duration time.Duration // workload length [45s]
	Quiet    time.Duration // fault-free tail of the run [10s]
	Clients  int           // [8]
	Keys     int           // [5]
	Bugs     string        // QUORUM_BUGS for the processes (needs a quorum_bugs build)
	Keep     bool          // keep the directory even if the run passes
	NoFaults bool

	forceFail bool // tests: treat the run as failed (to check the artifacts)
}

// Result is one run's outcome, written as one JSON line.
type Result struct {
	Seed      uint64         `json:"seed"`
	Nodes     int            `json:"nodes"`
	Bugs      string         `json:"bugs,omitempty"`
	Verdict   string         `json:"verdict"` // Ok, Illegal, Unknown, Stuck
	Violation string         `json:"violation,omitempty"`
	Ops       int            `json:"ops"`
	Definite  int            `json:"definite"`
	Unknown   int            `json:"unknown"`
	Faults    map[string]int `json:"faults"`
	CheckMS   int64          `json:"check_ms"`
	WallMS    int64          `json:"wall_ms"`
	Artifacts string         `json:"artifacts,omitempty"`
}

// Build compiles quorumd into dir (with the quorum_bugs tag if bugs).
func Build(dir string, bugs bool) (string, error) {
	out := filepath.Join(dir, "quorumd")
	args := []string{"build", "-o", out}
	if bugs {
		args = append(args, "-tags", "quorum_bugs")
	}
	args = append(args, "github.com/jsm05/quorum/cmd/quorumd")
	cmd := exec.Command("go", args...)
	if b, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("go build: %v\n%s", err, b)
	}
	return out, nil
}

// schedule is the fault log, with times from one monotonic clock.
type schedule struct {
	mu    sync.Mutex
	start time.Time
	lines []string
	count map[string]int
}

func (s *schedule) log(kind, format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	line := fmt.Sprintf("%+8.3fs %s", time.Since(s.start).Seconds(), fmt.Sprintf(format, args...))
	s.lines = append(s.lines, line)
	if kind != "" {
		s.count[kind]++
	}
}

// Run executes one run and returns its result. On failure (or with Keep)
// cfg.Dir holds everything needed to investigate: node logs and data,
// history.json, visualization.html, schedule.txt and result.json.
func Run(cfg Config) Result {
	if cfg.Duration <= 0 {
		cfg.Duration = 45 * time.Second
	}
	if cfg.Quiet <= 0 {
		cfg.Quiet = 10 * time.Second
	}
	if cfg.Clients <= 0 {
		cfg.Clients = 8
	}
	if cfg.Keys <= 0 {
		cfg.Keys = 5
	}
	start := time.Now()
	res := Result{Seed: cfg.Seed, Nodes: cfg.Nodes, Bugs: cfg.Bugs, Verdict: "Ok"}
	sched := &schedule{start: start, count: map[string]int{}}
	fail := func(verdict, why string) {
		if res.Verdict == "Ok" {
			res.Verdict, res.Violation = verdict, why
		}
	}
	defer func() { res.Faults = sched.count }()

	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		fail("Stuck", err.Error())
		return res
	}
	var env []string
	if cfg.Bugs != "" {
		env = append(env, "QUORUM_BUGS="+cfg.Bugs)
	}
	c, err := newCluster(cfg.Bin, cfg.Dir, cfg.Nodes, env)
	if err != nil {
		fail("Stuck", err.Error())
		return res
	}
	defer c.close()
	for _, id := range c.ids {
		if err := c.start(id); err != nil {
			fail("Stuck", err.Error())
			return res
		}
	}
	sched.log("", "started %d nodes", cfg.Nodes)
	if _, err := c.waitLeader(15 * time.Second); err != nil {
		fail("Stuck", err.Error())
		return finish(cfg, c, res, sched, nil, check.Result{})
	}

	// Workload: Clients goroutines through the real client library. The
	// recorder stamps every call and return in this process, from one
	// clock, so real-time order between clients is exact.
	rec := check.NewRecorder()
	var wlMu sync.Mutex
	wl := check.NewWorkload(rand.New(rand.NewPCG(cfg.Seed, 1)), cfg.Keys)
	var addrs []string
	for _, id := range c.ids {
		addrs = append(addrs, c.api[id])
	}
	// Half the clients behave like the normal client (stick to the
	// believed leader); half start every request at a random node, so a
	// node that wrongly believes it leads (paused, cut off) still gets
	// asked, as it would by clients with a stale view.
	sticky := client.New(addrs, client.Options{Deadline: 10 * time.Second, Seed: cfg.Seed + 1})
	spread := client.New(addrs, client.Options{Deadline: 10 * time.Second, Seed: cfg.Seed + 2, Spread: true})
	stopWork := make(chan struct{})
	var ops atomic.Int64
	var wg sync.WaitGroup
	ctx := context.Background()
	for i := 0; i < cfg.Clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			cl := sticky
			if i%2 == 1 {
				cl = spread
			}
			var sess *client.Session
			for {
				select {
				case <-stopWork:
					return
				default:
				}
				if sess == nil {
					s, err := cl.NewSession(ctx)
					if err != nil {
						continue
					}
					sess = s
				}
				wlMu.Lock()
				in := wl.Next(i)
				wlMu.Unlock()
				id := rec.Invoke(i, in)
				out, err := harness.Do(ctx, cl, sess, in)
				if err != nil {
					rec.Abandon(id)
					if in.Kind != check.OpGet {
						sess = nil
					}
					continue
				}
				rec.Complete(id, out)
				wlMu.Lock()
				wl.Observe(i, in, out)
				wlMu.Unlock()
				ops.Add(1)
			}
		}(i)
	}

	// Nemesis until the quiet tail, then heal everything.
	faultEnd := start.Add(cfg.Duration - cfg.Quiet)
	if !cfg.NoFaults {
		nemesis(c, rand.New(rand.NewPCG(cfg.Seed, 2)), faultEnd, sched)
	}
	healAll(c, sched)
	time.Sleep(time.Until(start.Add(cfg.Duration)))
	close(stopWork)
	wg.Wait()
	sched.log("", "workload stopped after %d definite operations", ops.Load())

	if err := c.converged(30 * time.Second); err != nil {
		fail("Stuck", "T12.4: "+err.Error())
	} else {
		sched.log("", "converged")
	}
	hist, err := rec.History()
	if err != nil {
		fail("Stuck", err.Error())
	}
	cr := check.Check(hist, 2*time.Minute)
	switch cr.Verdict {
	case check.Illegal:
		res.Verdict, res.Violation = "Illegal", "linearizability: Porcupine found no valid order for the client history"
	case check.Unknown:
		fail("Unknown", "checker ran out of time")
	}
	res.CheckMS = cr.Elapsed.Milliseconds()
	for _, op := range hist {
		res.Ops++
		if op.Output.Unknown {
			res.Unknown++
		} else {
			res.Definite++
		}
	}
	return finish(cfg, c, res, sched, hist, cr)
}

// finish writes the artifacts if the run failed (or Keep), or removes
// the directory.
func finish(cfg Config, c *cluster, res Result, sched *schedule, hist []check.Op, cr check.Result) Result {
	c.close()
	res.WallMS = time.Since(sched.start).Milliseconds()
	res.Faults = sched.count
	failed := res.Verdict != "Ok" || cfg.forceFail
	if !failed && !cfg.Keep {
		os.RemoveAll(cfg.Dir)
		return res
	}
	res.Artifacts = cfg.Dir
	write := func(name string, b []byte) { os.WriteFile(filepath.Join(cfg.Dir, name), b, 0o644) }
	write("schedule.txt", []byte(strings.Join(sched.lines, "\n")+"\n"))
	if b, err := json.MarshalIndent(hist, "", " "); err == nil {
		write("history.json", b)
	}
	if cr.Verdict != "" {
		if err := cr.Visualize(filepath.Join(cfg.Dir, "visualization.html")); err != nil {
			write("visualization.txt", []byte(err.Error()))
		}
	}
	b, _ := json.MarshalIndent(res, "", " ")
	write("result.json", b)
	return res
}

func healAll(c *cluster, sched *schedule) {
	c.heal()
	for _, id := range c.ids {
		c.resume(id)
		if !c.running(id) {
			c.start(id)
		}
	}
	sched.log("", "heal: all links pass, every node running")
}

// nemesis applies one fault at a time until end: apply, hold for a while,
// undo, rest. Kinds: SIGKILL and restart, SIGSTOP and SIGCONT (often the
// leader), partitions (one node isolated, or a minority cut off), one-way
// link loss, delayed links, and reset connections.
func nemesis(c *cluster, rng *rand.Rand, end time.Time, sched *schedule) {
	pick := func() raft.ID { return c.ids[rng.IntN(len(c.ids))] }
	leaderOr := func() raft.ID {
		if rng.IntN(2) == 0 {
			if l := c.leader(); l != raft.None {
				return l
			}
		}
		return pick()
	}
	hold := func(lo, hi time.Duration) {
		d := lo + time.Duration(rng.Int64N(int64(hi-lo)))
		if left := time.Until(end); d > left {
			d = max(left, 0)
		}
		time.Sleep(d)
	}
	kinds := []string{"kill", "pause", "partition", "isolate", "one-way", "delay", "reset"}
	if !canPause {
		kinds = slicesDelete(kinds, "pause")
	}
	time.Sleep(time.Second)
	for time.Now().Before(end) {
		switch kind := kinds[rng.IntN(len(kinds))]; kind {
		case "kill":
			id := leaderOr()
			c.kill(id)
			sched.log(kind, "kill -9 node %d", id)
			hold(200*time.Millisecond, 4*time.Second)
			c.start(id)
			sched.log("", "restart node %d", id)
		case "pause":
			id := leaderOr()
			if c.pause(id) == nil {
				sched.log(kind, "SIGSTOP node %d", id)
				hold(time.Second, 5*time.Second)
				c.resume(id)
				sched.log("", "SIGCONT node %d", id)
			}
		case "partition", "isolate":
			// isolate: one node (often the leader) alone. partition: a
			// random largest minority cut off from the majority.
			minority := map[raft.ID]bool{}
			if kind == "isolate" {
				minority[leaderOr()] = true
			} else {
				ids := append([]raft.ID(nil), c.ids...)
				rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
				for _, id := range ids[:(len(ids)-1)/2] {
					minority[id] = true
				}
			}
			c.setLinks(func(f, t raft.ID) (Mode, time.Duration) {
				if minority[f] != minority[t] {
					return Blackhole, 0
				}
				return Pass, 0
			})
			sched.log(kind, "partition: %v cut off from the rest", keys(minority))
			hold(time.Second, 6*time.Second)
			c.heal()
			sched.log("", "partition healed")
		case "one-way":
			f, t := pick(), pick()
			for t == f {
				t = pick()
			}
			c.links[[2]raft.ID{f, t}].Set(Blackhole, 0)
			sched.log(kind, "link %d -> %d drops everything", f, t)
			hold(time.Second, 6*time.Second)
			c.links[[2]raft.ID{f, t}].Set(Pass, 0)
			sched.log("", "link %d -> %d passes again", f, t)
		case "delay":
			d := time.Duration(10+rng.IntN(140)) * time.Millisecond
			c.setLinks(func(_, _ raft.ID) (Mode, time.Duration) {
				if rng.IntN(2) == 0 {
					return Delay, d
				}
				return Pass, 0
			})
			sched.log(kind, "about half the links delayed by %v", d)
			hold(time.Second, 6*time.Second)
			c.heal()
			sched.log("", "delays removed")
		case "reset":
			id := pick()
			for k, l := range c.links {
				if k[0] == id || k[1] == id {
					l.Set(Reset, 0)
				}
			}
			sched.log(kind, "connections of node %d reset", id)
			hold(200*time.Millisecond, time.Second)
			c.heal()
			sched.log("", "node %d links pass again", id)
		}
		hold(300*time.Millisecond, 2*time.Second)
	}
}

func keys(m map[raft.ID]bool) []int {
	var out []int
	for k := range m {
		out = append(out, int(k))
	}
	sort.Ints(out)
	return out
}

func slicesDelete(s []string, v string) []string {
	var out []string
	for _, x := range s {
		if x != v {
			out = append(out, x)
		}
	}
	return out
}
