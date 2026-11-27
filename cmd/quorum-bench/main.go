// Command quorum-bench measures Quorum (EVAL_AND_METRICS sections 5 and 7).
//
//	quorum-bench rig                       # machine description and fsync probe
//	quorum-bench suite --nodes 3 --config D --workload W1
//	    closed loop over --sessions to find the peak, then open loop at
//	    --loads of that peak; one JSON object per suite to --out
//
// Extra quorumd flags (ablations) go after --flags, e.g.
// --flags "--batch-cap=1". Run from the repository root (it builds quorumd).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jsm05/quorum/client"
	"github.com/jsm05/quorum/internal/bench"
	"github.com/jsm05/quorum/internal/lsm"
	"github.com/jsm05/quorum/internal/server"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "quorum-bench:", err)
		os.Exit(1)
	}
}

func run(args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: quorum-bench rig | suite [flags]")
	}
	switch args[0] {
	case "rig":
		fs := flag.NewFlagSet("rig", flag.ContinueOnError)
		dir := fs.String("dir", ".", "directory on the disk to probe")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		r, err := bench.CaptureRig(*dir)
		if err != nil {
			return err
		}
		return json.NewEncoder(stdout).Encode(r)
	case "suite":
		return suite(args[1:], stdout)
	case "lsm":
		fs := flag.NewFlagSet("lsm", flag.ContinueOnError)
		keys := fs.Int("keys", 1000000, "keys to load")
		value := fs.Int("value", 100, "value bytes")
		out := fs.String("out", "", "write the JSON result here")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		dir, err := os.MkdirTemp("", "quorum-lsm")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		r, err := bench.EngineBench(dir, *keys, *value)
		if err != nil {
			return err
		}
		return writeResult(*out, stdout, r)
	case "recovery":
		return recovery(args[1:], stdout)
	}
	return fmt.Errorf("unknown command %q", args[0])
}

// Suite is one suite's full output.
type Suite struct {
	Label    string               `json:"label"`
	Rig      bench.Rig            `json:"rig"`
	Nodes    int                  `json:"nodes"`
	Config   string               `json:"config"`
	Workload string               `json:"workload"`
	Flags    string               `json:"flags,omitempty"`
	Preload  int                  `json:"preload"`
	Warmup   string               `json:"warmup"`
	Measure  string               `json:"measure"`
	Closed   []bench.ClosedResult `json:"closed"`
	Peak     Peak                 `json:"peak"`
	Open     []OpenRun            `json:"open"`
	Profile  string               `json:"profile,omitempty"`
	Engine   *EngineDelta         `json:"leader_engine,omitempty"`
	Repl     *Replication         `json:"replication,omitempty"`
}

// Replication is what the leader sent to its peers per committed entry
// during the suite's runs (EVAL 9, bytes replicated per write). Empty if
// the leader changed.
type Replication struct {
	Bytes         int64   `json:"bytes_sent"`
	Entries       uint64  `json:"entries_committed"`
	BytesPerEntry float64 `json:"bytes_per_entry"`
}

// replSample reads the leader's bytes sent to peers and its commit index.
func replSample(c *bench.Cluster) (lead int, bytes int64, commit uint64, err error) {
	if lead, err = c.Leader(60 * time.Second); err != nil {
		return
	}
	text, err := c.Metrics(lead)
	if err != nil {
		return
	}
	for _, line := range strings.Split(text, "\n") {
		if v, ok := strings.CutPrefix(line, "quorum_transport_sent_bytes_total "); ok {
			bytes, err = strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				return
			}
		}
	}
	st, err := c.Status(lead)
	if err != nil {
		return
	}
	return lead, bytes, st.Commit, nil
}

// EngineDelta is the leader engine's work during the suite's runs
// (after the preload): EVAL 7 write and space amplification under W1.
type EngineDelta struct {
	UserBytes     int64   `json:"user_bytes"`
	WrittenBytes  int64   `json:"written_bytes"` // WAL + flushes + compactions
	WriteAmp      float64 `json:"write_amp"`
	SpaceAmp      float64 `json:"space_amp_at_end"`
	FilesPerLevel []int   `json:"files_per_level_at_end"`
	Seconds       float64 `json:"seconds"`
}

// Peak is the best closed-loop point with an error rate under 0.1%.
type Peak struct {
	Sessions int     `json:"sessions"`
	Median   float64 `json:"median_ops_per_s"`
	Min      float64 `json:"min_ops_per_s"`
	Max      float64 `json:"max_ops_per_s"`
}

// OpenRun is one open-loop load level, with the leader's time breakdown
// for that run (EVAL 5.7).
type OpenRun struct {
	Load      float64                    `json:"load"`
	Runs      []bench.OpenResult         `json:"runs"`
	Breakdown map[string]bench.Breakdown `json:"leader_breakdown"`
	// Followers: the same server-side histograms on every other node, keyed
	// by node id. Histogram max is since the process started.
	Followers map[string]map[string]bench.Breakdown `json:"follower_breakdown,omitempty"`
}

func suite(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("suite", flag.ContinueOnError)
	nodes := fs.Int("nodes", 3, "cluster size")
	config := fs.String("config", "D", "L (loopback) or D (0.5 ms added each way)")
	workload := fs.String("workload", "W1", "W1, W2 or W3")
	sessions := fs.String("sessions", "1,8,32,128,512", "closed-loop session counts")
	loads := fs.String("loads", "0.25,0.5,0.75", "open-loop rates as fractions of the peak (empty: skip)")
	warmup := fs.Duration("warmup", 20*time.Second, "warm-up per run")
	measure := fs.Duration("measure", 60*time.Second, "measured time per closed-loop run")
	openMeasure := fs.Duration("open-measure", 120*time.Second, "measured time per open-loop run")
	reps := fs.Int("reps", 3, "repetitions")
	preload := fs.Int("preload", 100000, "items to preload")
	workers := fs.Int("open-workers", 512, "open-loop sessions (requests in flight at most)")
	extra := fs.String("flags", "", "extra quorumd flags")
	label := fs.String("label", "", "name for this suite")
	out := fs.String("out", "", "append the suite's JSON to this file")
	profile := fs.String("profile", "", "write a CPU profile of the leader at the peak to this file")
	bin := fs.String("bin", "", "prebuilt quorumd")
	keep := fs.Bool("keep", false, "keep the data directories")
	rateBase := fs.Float64("rate-base", 0, "open-loop rates are fractions of this (default: this suite's peak)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	work, err := os.MkdirTemp("", "quorum-bench")
	if err != nil {
		return err
	}
	if !*keep {
		defer os.RemoveAll(work)
	}
	if *bin == "" {
		*bin = filepath.Join(work, "quorumd")
		if b, err := exec.Command("go", "build", "-o", *bin, "./cmd/quorumd").CombinedOutput(); err != nil {
			return fmt.Errorf("go build: %v\n%s", err, b)
		}
	}
	rig, err := bench.CaptureRig(work)
	if err != nil {
		return err
	}
	flags := strings.Fields(*extra)
	if *config == "D" {
		flags = append(flags, "--inject-peer-delay=500us")
	}
	logf := func(format string, a ...any) {
		fmt.Fprintf(stdout, "%s "+format+"\n", append([]any{time.Now().Format("15:04:05")}, a...)...)
	}

	c, err := bench.StartCluster(*bin, work, *nodes, flags)
	if err != nil {
		return err
	}
	defer c.Stop()
	ctx := context.Background()
	cl := client.New(c.APIs, client.Options{Deadline: 10 * time.Second})
	keys := max(*preload, 1)
	if *workload != "W3" || *preload > 0 {
		logf("preloading %d items of %d bytes", *preload, bench.ItemSize)
		start := time.Now()
		if err := bench.Preload(ctx, cl, *preload, 64); err != nil {
			return err
		}
		logf("preloaded in %v", time.Since(start).Round(time.Second))
	}
	s := Suite{Label: *label, Rig: rig, Nodes: *nodes, Config: *config, Workload: *workload, Flags: *extra,
		Preload: *preload, Warmup: warmup.String(), Measure: measure.String()}

	var counts []int
	for _, f := range strings.Split(*sessions, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil {
			return err
		}
		counts = append(counts, n)
	}
	engineStart, _ := engineReport(c)
	engineT0 := time.Now()
	lead0, bytes0, commit0, replErr := replSample(c)
	maxWorkers := max(slices.Max(counts), *workers)
	w, err := bench.NewWorkload(ctx, *workload, cl, maxWorkers, keys, 1)
	if err != nil {
		return err
	}
	for _, n := range counts {
		var tps []float64
		for r := 0; r < *reps; r++ {
			profDone := make(chan error, 1)
			profiling := *profile != "" && n == slices.Max(counts) && r == 0
			if profiling {
				lead, _ := c.Leader(60 * time.Second)
				go func() {
					time.Sleep(*warmup)
					d := max(min(*measure-2*time.Second, 30*time.Second), time.Second)
					profDone <- c.Profile(lead, d, *profile)
				}()
			}
			res := bench.ClosedLoop(ctx, n, *warmup, *measure, w.Op())
			if profiling {
				if err := <-profDone; err != nil {
					logf("profile: %v", err)
				} else {
					s.Profile = *profile
				}
			}
			s.Closed = append(s.Closed, res)
			tps = append(tps, res.Throughput)
			logf("closed %4d sessions: %8.0f ops/s, errors %.3f%%, p50 %.2f ms, p99 %.2f ms",
				n, res.Throughput, 100*res.ErrorRate, res.Latency.P50, res.Latency.P99)
		}
		slices.Sort(tps)
		ok := true
		for _, r := range s.Closed[len(s.Closed)-*reps:] {
			ok = ok && r.ErrorRate < 0.001
		}
		if med := tps[len(tps)/2]; ok && med > s.Peak.Median {
			s.Peak = Peak{Sessions: n, Median: med, Min: tps[0], Max: tps[len(tps)-1]}
		}
	}
	logf("peak: %.0f ops/s at %d sessions", s.Peak.Median, s.Peak.Sessions)

	if *loads != "" {
		lead, err := c.Leader(60 * time.Second)
		if err != nil {
			return err
		}
		base := s.Peak.Median
		if *rateBase > 0 {
			base = *rateBase
		}
		for _, f := range strings.Split(*loads, ",") {
			frac, err := strconv.ParseFloat(strings.TrimSpace(f), 64)
			if err != nil {
				return err
			}
			o := OpenRun{Load: frac, Breakdown: map[string]bench.Breakdown{}, Followers: map[string]map[string]bench.Breakdown{}}
			befores := make([]string, len(c.APIs))
			for i := range c.APIs {
				befores[i], _ = c.Metrics(i)
			}
			before := befores[lead]
			for r := 0; r < *reps; r++ {
				res := bench.OpenLoop(ctx, frac*base, *workers, *warmup, *openMeasure, uint64(r+1), w.Op())
				o.Runs = append(o.Runs, res)
				logf("open %3.0f%% (%6.0f/s): achieved %6.0f/s valid %v, p50 %.2f p99 %.2f p99.9 %.2f max %.2f ms",
					100*frac, res.TargetRate, res.AchievedRate, res.Valid, res.Latency.P50, res.Latency.P99, res.Latency.P999, res.Latency.Max)
			}
			after, _ := c.Metrics(lead)
			hb, ha := bench.ParseHists(before), bench.ParseHists(after)
			for name, h := range ha {
				o.Breakdown[strings.TrimPrefix(name, "quorum_")] = h.Sub(hb[name]).Breakdown()
			}
			for i := range c.APIs {
				if i == lead {
					continue
				}
				aft, err := c.Metrics(i)
				if err != nil {
					continue
				}
				fb, fa := bench.ParseHists(befores[i]), bench.ParseHists(aft)
				m := map[string]bench.Breakdown{}
				for name, h := range fa {
					m[strings.TrimPrefix(name, "quorum_")] = h.Sub(fb[name]).Breakdown()
				}
				o.Followers[strconv.Itoa(i+1)] = m
			}
			s.Open = append(s.Open, o)
		}
	}
	if end, err := engineReport(c); err == nil && engineStart != nil {
		w := func(m lsm.Metrics) int64 { return m.WALBytes + m.FlushBytes + m.CompactionBytes }
		d := &EngineDelta{UserBytes: end.Metrics.UserBytes - engineStart.Metrics.UserBytes,
			WrittenBytes: w(end.Metrics) - w(engineStart.Metrics), SpaceAmp: end.SpaceAmp,
			FilesPerLevel: end.Metrics.FilesPerLevel[:], Seconds: time.Since(engineT0).Seconds()}
		if d.UserBytes > 0 {
			d.WriteAmp = float64(d.WrittenBytes) / float64(d.UserBytes)
		}
		s.Engine = d
		logf("leader engine during the runs: write amp %.2f, space amp %.2f, files per level %v", d.WriteAmp, d.SpaceAmp, d.FilesPerLevel)
	}
	if lead1, bytes1, commit1, err := replSample(c); err == nil && replErr == nil && lead1 == lead0 && commit1 > commit0 {
		s.Repl = &Replication{Bytes: bytes1 - bytes0, Entries: commit1 - commit0}
		s.Repl.BytesPerEntry = float64(s.Repl.Bytes) / float64(s.Repl.Entries)
		logf("leader sent %.0f bytes to its peers per committed entry", s.Repl.BytesPerEntry)
	}
	b, _ := json.Marshal(s)
	if *out != "" {
		f, err := os.OpenFile(*out, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		defer f.Close()
		fmt.Fprintln(f, string(b))
	}
	return nil
}

func writeResult(out string, stdout io.Writer, v any) error {
	b, err := json.MarshalIndent(v, "", " ")
	if err != nil {
		return err
	}
	fmt.Fprintln(stdout, string(b))
	if out != "" {
		return os.WriteFile(out, append(b, '\n'), 0o644)
	}
	return nil
}

// Recovery is EVAL 7's recovery and snapshot-transfer measurements.
type Recovery struct {
	Rig             bench.Rig `json:"rig"`
	Items           int       `json:"items"`
	Flags           string    `json:"flags"`
	DataBytes       int64     `json:"data_bytes_per_node"`
	RestartSeconds  float64   `json:"restart_seconds"`  // kill -9 a follower, start, caught up
	SnapshotSeconds float64   `json:"snapshot_seconds"` // follower down for 30,000 writes, start, caught up through InstallSnapshot
	SnapIndex       uint64    `json:"snap_index_installed"`
}

func dirSize(dir string) int64 {
	var n int64
	filepath.Walk(dir, func(_ string, fi os.FileInfo, err error) error {
		if err == nil && !fi.IsDir() {
			n += fi.Size()
		}
		return nil
	})
	return n
}

func recovery(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("recovery", flag.ContinueOnError)
	items := fs.Int("items", 200000, "items of 1 KB to load before the measurements")
	extra := fs.String("flags", "", "extra quorumd flags")
	bin := fs.String("bin", "", "prebuilt quorumd")
	out := fs.String("out", "", "write the JSON result here")
	keep := fs.Bool("keep", false, "keep the data directories and node logs")
	if err := fs.Parse(args); err != nil {
		return err
	}
	work, err := os.MkdirTemp("", "quorum-recovery")
	if err != nil {
		return err
	}
	if *keep {
		fmt.Fprintf(stdout, "keeping %s\n", work)
	} else {
		defer os.RemoveAll(work)
	}
	rig, err := bench.CaptureRig(work)
	if err != nil {
		return err
	}
	flags := append(strings.Fields(*extra), "--inject-peer-delay=500us", "--snapshot-threshold=10000")
	if *bin == "" {
		*bin = filepath.Join(work, "quorumd")
		if b, err := exec.Command("go", "build", "-o", *bin, "./cmd/quorumd").CombinedOutput(); err != nil {
			return fmt.Errorf("go build: %v\n%s", err, b)
		}
	}
	c, err := bench.StartCluster(*bin, work, 3, flags)
	if err != nil {
		return err
	}
	defer c.Stop()
	ctx := context.Background()
	cl := client.New(c.APIs, client.Options{Deadline: 10 * time.Second})
	start := time.Now()
	if err := bench.Preload(ctx, cl, *items, 64); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "loaded %d items in %v\n", *items, time.Since(start).Round(time.Second))
	lead, err := c.Leader(60 * time.Second)
	if err != nil {
		return err
	}
	f := (lead + 1) % 3
	r := Recovery{Rig: rig, Items: *items, Flags: strings.Join(flags, " "), DataBytes: dirSize(c.DataDir(f))}
	caughtUp := func() (float64, uint64, error) {
		t0 := time.Now()
		for time.Since(t0) < 10*time.Minute {
			ls, err1 := c.Status(lead)
			fst, err2 := c.Status(f)
			if err1 == nil && err2 == nil && fst.Applied >= ls.Commit && ls.Commit > 0 {
				return time.Since(t0).Seconds(), fst.SnapIndex, nil
			}
			time.Sleep(20 * time.Millisecond)
		}
		return 0, 0, fmt.Errorf("follower %d did not catch up in 10 minutes", f+1)
	}
	c.Kill(f)
	if err := c.Start(f); err != nil {
		return err
	}
	if r.RestartSeconds, _, err = caughtUp(); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "restart of follower %d with %d MB: ready in %.2f s\n", f+1, r.DataBytes>>20, r.RestartSeconds)
	// Snapshot transfer: the follower stays down while the cluster takes
	// 30,000 more writes (three times the log threshold), so the leader has
	// cut its log past the follower and must send the state. (Wiping the
	// follower's disk instead would be outside Raft's fault model: the leader
	// never lowers what it knows a follower holds.)
	c.Kill(f)
	if err := bench.Preload(ctx, cl, 30000, 64); err != nil {
		return err
	}
	if err := c.Start(f); err != nil {
		return err
	}
	if r.SnapshotSeconds, r.SnapIndex, err = caughtUp(); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "follower %d, down for 30,000 writes, caught up through InstallSnapshot (index %d) in %.2f s\n", f+1, r.SnapIndex, r.SnapshotSeconds)
	return writeResult(*out, stdout, r)
}

// engineReport fetches the leader's /debug/engine (nil if not an LSM).
func engineReport(c *bench.Cluster) (*server.EngineReport, error) {
	lead, err := c.Leader(60 * time.Second)
	if err != nil {
		return nil, err
	}
	res, err := http.Get("http://" + c.APIs[lead] + "/debug/engine")
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return nil, fmt.Errorf("debug/engine: %s", res.Status)
	}
	var rep server.EngineReport
	return &rep, json.NewDecoder(res.Body).Decode(&rep)
}
