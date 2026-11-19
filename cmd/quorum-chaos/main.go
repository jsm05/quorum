// Command quorum-chaos runs real quorumd processes under faults (M12):
// every peer link through a TCP fault proxy, a nemesis that SIGKILLs,
// SIGSTOPs and partitions, a workload through the real client library,
// and Porcupine on the history.
//
//	quorum-chaos --runs 100 --out results/m12-chaos.jsonl
//	quorum-chaos --runs 20 --bug B01        # a planted bug must be caught
//
// Run r uses 5 nodes when r mod 10 is 7, 8 or 9, else 3 (70/30). A failing
// run keeps its directory under --artifacts. Exit status 1 if any run
// failed, or, with --bug, if no run caught the bug. Run it from the
// repository root (it builds quorumd with go build).
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jsm05/quorum/internal/chaos"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "quorum-chaos:", err)
		os.Exit(1)
	}
}

func run(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("quorum-chaos", flag.ContinueOnError)
	runs := fs.Int("runs", 1, "number of runs")
	first := fs.Int("first", 1, "number of the first run (and its seed)")
	nodes := fs.Int("nodes", 0, "cluster size for every run (0: the 70/30 mix of 3 and 5)")
	duration := fs.Duration("duration", 45*time.Second, "workload length per run")
	quiet := fs.Duration("quiet", 10*time.Second, "fault-free tail of each run")
	bug := fs.String("bug", "", "planted bug(s) to turn on, e.g. B01 (builds quorumd with the quorum_bugs tag)")
	stopOnFail := fs.Bool("stop-on-fail", false, "stop at the first failing run (planted-bug hunts)")
	out := fs.String("out", "", "append one JSON line per run to this file")
	artifacts := fs.String("artifacts", "out/chaos", "directory for run directories")
	keep := fs.Bool("keep", false, "keep every run's directory, not just failing ones")
	bin := fs.String("bin", "", "prebuilt quorumd (default: build one)")
	failover := fs.Int("failover", 0, "instead of chaos runs: the failover benchmark with this many leader kills (EVAL 6)")
	nodeFlags := fs.String("node-flags", "--inject-peer-delay=500us", "extra quorumd flags for the failover benchmark")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *bin == "" {
		tmp, err := os.MkdirTemp("", "quorum-chaos-bin")
		if err != nil {
			return err
		}
		defer os.RemoveAll(tmp)
		if *bin, err = chaos.Build(tmp, *bug != ""); err != nil {
			return err
		}
	}
	if *failover > 0 {
		return runFailover(*bin, *artifacts, *failover, strings.Fields(*nodeFlags), *out, stdout)
	}
	var jsonOut io.Writer = io.Discard
	if *out != "" {
		f, err := os.OpenFile(*out, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		defer f.Close()
		jsonOut = f
	}
	counts := map[string]int{}
	ops, unknown := 0, 0
	start := time.Now()
	for r := *first; r < *first+*runs; r++ {
		n := *nodes
		if n == 0 {
			n = 3
			if r%10 >= 7 {
				n = 5
			}
		}
		res := chaos.Run(chaos.Config{Bin: *bin, Dir: filepath.Join(*artifacts, fmt.Sprintf("run-%04d", r)), Nodes: n,
			Seed: uint64(r), Duration: *duration, Quiet: *quiet, Bugs: *bug, Keep: *keep})
		b, _ := json.Marshal(res)
		fmt.Fprintln(jsonOut, string(b))
		counts[res.Verdict]++
		ops += res.Definite
		unknown += res.Unknown
		line := fmt.Sprintf("run %d (%d nodes): %s, %d definite ops, %d unknown, faults %v", r, n, res.Verdict, res.Definite, res.Unknown, res.Faults)
		if res.Verdict != "Ok" {
			line += fmt.Sprintf("\n  %s\n  artifacts: %s", res.Violation, res.Artifacts)
		}
		fmt.Fprintln(stdout, line)
		if *stopOnFail && res.Verdict != "Ok" {
			break
		}
	}
	fmt.Fprintf(stdout, "%d runs in %v: Ok %d, Illegal %d, Unknown %d, Stuck %d; %d definite operations, %d unknown outcomes\n",
		counts["Ok"]+counts["Illegal"]+counts["Unknown"]+counts["Stuck"], time.Since(start).Round(time.Second),
		counts["Ok"], counts["Illegal"], counts["Unknown"], counts["Stuck"], ops, unknown)
	// Exit status for CI: with a planted bug the harness must have caught
	// it; without one every run must have passed.
	switch {
	case *bug != "" && counts["Illegal"] == 0:
		return fmt.Errorf("planted bug %s was not caught", *bug)
	case *bug == "" && counts["Ok"] != *runs:
		return fmt.Errorf("%d of %d runs failed", *runs-counts["Ok"], *runs)
	}
	return nil
}

func runFailover(bin, dir string, trials int, flags []string, out string, stdout io.Writer) error {
	res, err := chaos.Failover(chaos.FailoverConfig{Bin: bin, Dir: filepath.Join(dir, "failover"), Trials: trials, Extra: flags, Seed: 1,
		Log: func(f string, a ...any) { fmt.Fprintf(stdout, f+"\n", a...) }})
	if out != "" {
		f, ferr := os.Create(out)
		if ferr != nil {
			return ferr
		}
		for _, t := range res {
			b, _ := json.Marshal(t)
			fmt.Fprintln(f, string(b))
		}
		f.Close()
	}
	if err != nil {
		return err
	}
	col := func(get func(chaos.Trial) float64) []float64 {
		var xs []float64
		for _, t := range res {
			xs = append(xs, get(t))
		}
		return xs
	}
	fo := col(func(t chaos.Trial) float64 { return t.FailoverMS })
	split := 0
	for _, t := range res {
		if t.ExtraTerms > 0 {
			split++
		}
	}
	fmt.Fprintf(stdout, "failover over %d kills: p50 %.0f ms, p95 %.0f, p99 %.0f, max %.0f; elections needing more than one term: %d\n",
		len(res), chaos.Percentile(fo, .5), chaos.Percentile(fo, .95), chaos.Percentile(fo, .99), chaos.Percentile(fo, 1), split)
	return nil
}
