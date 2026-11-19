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
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jsm05/quorum/client"
	"github.com/jsm05/quorum/internal/bench"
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
				lead, _ := c.Leader(5 * time.Second)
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
		lead, err := c.Leader(5 * time.Second)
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
			o := OpenRun{Load: frac, Breakdown: map[string]bench.Breakdown{}}
			before, _ := c.Metrics(lead)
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
			s.Open = append(s.Open, o)
		}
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
