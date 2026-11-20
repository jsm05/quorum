package chaos

import (
	"bufio"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jsm05/quorum/client"
	"github.com/jsm05/quorum/internal/raft"
)

// FailoverConfig is the failover benchmark (EVAL 6).
type FailoverConfig struct {
	Bin    string
	Dir    string
	Trials int     // [200]
	Rate   float64 // background writes per second [500]
	Extra  []string
	Seed   uint64
	Log    func(format string, args ...any)
}

// Trial is one leader kill.
type Trial struct {
	Leader       int     `json:"leader"`
	NewLeader    int     `json:"new_leader"`
	FailoverMS   float64 `json:"failover_ms"`    // kill -> first success of a write sent after the kill
	UnavailMS    float64 `json:"unavailable_ms"` // last success before the kill -> first success after
	DetectMS     float64 `json:"detect_ms"`      // kill -> first pre-vote (a node became PreCandidate)
	ElectMS      float64 `json:"elect_ms"`       // first pre-vote -> a leader elected
	CommitMS     float64 `json:"commit_ms"`      // elected -> its first entry committed
	ClientMS     float64 `json:"client_ms"`      // first entry committed -> first client success
	ExtraTerms   int     `json:"extra_terms"`    // terms beyond the one election that was needed (split votes)
	BreakdownErr string  `json:"breakdown_error,omitempty"`
}

type write struct{ sent, done time.Time }

// Failover runs Trials leader kills against a 3-node cluster under a
// steady open-loop write load and measures each one from the harness's
// clock; the phase breakdown comes from the nodes' logs (same machine,
// same clock).
func Failover(cfg FailoverConfig) ([]Trial, error) {
	if cfg.Trials <= 0 {
		cfg.Trials = 200
	}
	if cfg.Rate <= 0 {
		cfg.Rate = 500
	}
	if cfg.Log == nil {
		cfg.Log = func(string, ...any) {}
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	c, err := newCluster(cfg.Bin, cfg.Dir, 3, nil)
	if err != nil {
		return nil, err
	}
	c.extra = cfg.Extra
	defer c.close()
	for _, id := range c.ids {
		if err := c.start(id); err != nil {
			return nil, err
		}
	}
	if _, err := c.waitLeader(15 * time.Second); err != nil {
		return nil, err
	}

	// Background load: Poisson arrivals at Rate, 16 sessions.
	var addrs []string
	for _, id := range c.ids {
		addrs = append(addrs, c.api[id])
	}
	cl := client.New(addrs, client.Options{Deadline: 10 * time.Second, Seed: cfg.Seed})
	var mu sync.Mutex
	var writes []write
	stop := make(chan struct{})
	arrivals := make(chan struct{}, 100000)
	go func() {
		rng := rand.New(rand.NewPCG(cfg.Seed, 3))
		next := time.Now()
		for {
			next = next.Add(time.Duration(rng.ExpFloat64() / cfg.Rate * float64(time.Second)))
			select {
			case <-stop:
				close(arrivals)
				return
			case <-time.After(time.Until(next)):
				arrivals <- struct{}{}
			}
		}
	}()
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var s *client.Session
			for range arrivals {
				for s == nil {
					ns, err := cl.NewSession(context.Background())
					if err == nil {
						s = ns
					}
				}
				sent := time.Now()
				_, err := s.Update(context.Background(), fmt.Sprintf("k%d", i), client.Update{Add: map[string]client.AttrValue{"v": client.N(1)}}, nil)
				if err != nil {
					s = nil
					continue
				}
				mu.Lock()
				writes = append(writes, write{sent, time.Now()})
				mu.Unlock()
			}
		}(i)
	}
	defer func() { close(stop); wg.Wait() }()

	rng := rand.New(rand.NewPCG(cfg.Seed, 4))
	var trials []Trial
	for t := 0; t < cfg.Trials; t++ {
		lead, err := c.waitLeader(15 * time.Second)
		if err != nil {
			return trials, err
		}
		if err := c.caughtUp(lead, 60*time.Second); err != nil {
			return trials, fmt.Errorf("trial %d: %w", t, err)
		}
		st, _ := c.status(lead)
		time.Sleep(time.Duration(rng.Int64N(int64(time.Second)))) // land anywhere between heartbeats
		kill := time.Now()
		c.kill(lead)
		var tr Trial
		tr.Leader = int(lead)
		var first, lastBefore time.Time
		deadline := kill.Add(30 * time.Second)
		for time.Now().Before(deadline) {
			mu.Lock()
			for _, w := range writes {
				if w.done.Before(kill) && w.done.After(lastBefore) {
					lastBefore = w.done
				}
				if w.sent.After(kill) && (first.IsZero() || w.done.Before(first)) {
					first = w.done
				}
			}
			mu.Unlock()
			if !first.IsZero() {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if first.IsZero() {
			return trials, fmt.Errorf("trial %d: no write succeeded within 30 s of the kill", t)
		}
		tr.FailoverMS = msSince(kill, first)
		tr.UnavailMS = msSince(lastBefore, first)
		newLead, err := c.waitLeader(15 * time.Second)
		if err != nil {
			return trials, err
		}
		tr.NewLeader = int(newLead)
		if nst, err := c.status(newLead); err == nil {
			tr.ExtraTerms = int(nst.Term) - int(st.Term) - 1
		}
		breakdown(c, &tr, kill, first)
		trials = append(trials, tr)
		cfg.Log("trial %3d: leader %d killed, %d took over in %.0f ms (detect %.0f, elect %.0f, commit %.0f, client %.0f), extra terms %d",
			t+1, tr.Leader, tr.NewLeader, tr.FailoverMS, tr.DetectMS, tr.ElectMS, tr.CommitMS, tr.ClientMS, tr.ExtraTerms)
		mu.Lock()
		writes = slices.DeleteFunc(writes, func(w write) bool { return w.done.Before(kill) })
		mu.Unlock()
		if err := c.start(lead); err != nil {
			return trials, err
		}
	}
	return trials, nil
}

// caughtUp waits until every node has applied everything the leader had
// committed when the wait began. Under the background load the state hashes
// never match at one instant, so this is the failover benchmark's version of
// "all nodes are caught up" (EVAL 6); the chaos runs keep the hash check.
func (c *cluster) caughtUp(lead raft.ID, timeout time.Duration) error {
	st, err := c.status(lead)
	if err != nil {
		return err
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		behind := 0
		for _, id := range c.ids {
			s, err := c.status(id)
			if err != nil || s.Applied < st.Commit {
				behind++
			}
		}
		if behind == 0 {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("nodes not caught up to %d after %v", st.Commit, timeout)
}

func msSince(a, b time.Time) float64 { return float64(b.Sub(a).Microseconds()) / 1000 }

// breakdown reads the survivors' logs for the phases after kill.
func breakdown(c *cluster, tr *Trial, kill, first time.Time) {
	var pre, elected, committed time.Time
	for _, id := range c.ids {
		if int(id) == tr.Leader {
			continue
		}
		f, err := os.Open(filepath.Join(c.dir, fmt.Sprintf("node%d.log", id)))
		if err != nil {
			continue
		}
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			line := sc.Text()
			ts, ok := logTime(line)
			if !ok || ts.Before(kill) || ts.After(first.Add(time.Second)) {
				continue
			}
			switch {
			case strings.Contains(line, "role=PreCandidate") && pre.IsZero():
				pre = ts
			case strings.Contains(line, "role=Leader") && elected.IsZero():
				elected = ts
			case strings.Contains(line, "committed its first entry") && committed.IsZero():
				committed = ts
			}
		}
		f.Close()
	}
	if pre.IsZero() || elected.IsZero() || committed.IsZero() {
		tr.BreakdownErr = "a phase is missing from the logs"
		return
	}
	tr.DetectMS = msSince(kill, pre)
	tr.ElectMS = msSince(pre, elected)
	tr.CommitMS = msSince(elected, committed)
	tr.ClientMS = msSince(committed, first)
}

// logTime parses slog's time=... field.
func logTime(line string) (time.Time, bool) {
	i := strings.Index(line, "time=")
	if i < 0 {
		return time.Time{}, false
	}
	f := strings.Fields(line[i+5:])
	if len(f) == 0 {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, f[0])
	return t, err == nil
}

// Percentile returns the q-quantile of xs (nearest rank).
func Percentile(xs []float64, q float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := slices.Clone(xs)
	slices.Sort(s)
	i := int(float64(len(s))*q+0.999999) - 1
	return s[min(max(i, 0), len(s)-1)]
}
