// Command quorum-sim runs seeded simulations and checks each run for
// linearizability.
//
//	quorum-sim --system toy-pb --profile mixed --seeds 1-200
//	quorum-sim --system toy-pb --profile mixed --replay 17
//
// Each run is a pure function of its seed: --replay gives the identical run,
// with a full event trace and, if the run failed, an HTML visualisation of
// the history the checker could not explain.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jsm05/quorum/internal/check"
	"github.com/jsm05/quorum/internal/sim"
	"github.com/jsm05/quorum/internal/sim/toy"
)

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "quorum-sim:", err)
		os.Exit(1)
	}
}

type options struct {
	system, profile    string
	nodes, clients     int
	keys               int
	seed               uint64
	seeds              string
	replay             uint64
	faultTime, quiesce time.Duration
	out, trace, outDir string
	appendOut          bool
}

func run(args []string, stdout, stderr io.Writer) error {
	var o options
	fs := flag.NewFlagSet("quorum-sim", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.system, "system", "toy-single", "system under test: "+strings.Join(systemNames(), ", "))
	fs.StringVar(&o.profile, "profile", "mixed", "fault profile: "+strings.Join(sim.ProfileNames(), ", "))
	fs.IntVar(&o.nodes, "nodes", 3, "number of servers (toy-single always uses 1)")
	fs.IntVar(&o.clients, "clients", 8, "number of clients")
	fs.IntVar(&o.keys, "keys", 5, "number of keys")
	fs.Uint64Var(&o.seed, "seed", 0, "run one seed")
	fs.StringVar(&o.seeds, "seeds", "", "run a range of seeds, e.g. 1-200")
	fs.Uint64Var(&o.replay, "replay", 0, "replay one seed with a full trace")
	fs.DurationVar(&o.faultTime, "fault-time", 60*time.Second, "virtual time with faults")
	fs.DurationVar(&o.quiesce, "quiesce", 15*time.Second, "virtual time after the final heal")
	fs.StringVar(&o.out, "out", "", "write one JSON line per run to this file")
	fs.BoolVar(&o.appendOut, "append", false, "append to --out instead of replacing it")
	fs.StringVar(&o.trace, "trace", "", "trace file for --replay (default out/trace-<system>-<seed>.txt)")
	fs.StringVar(&o.outDir, "artifacts", "out", "directory for traces and violation pages")
	if err := fs.Parse(args); err != nil {
		return err
	}

	newProc, ok := toy.Systems[o.system]
	if !ok {
		return fmt.Errorf("unknown system %q (have %s)", o.system, strings.Join(systemNames(), ", "))
	}
	profile, ok := sim.Profiles[o.profile]
	if !ok {
		return fmt.Errorf("unknown profile %q (have %s)", o.profile, strings.Join(sim.ProfileNames(), ", "))
	}
	if o.system == "toy-single" {
		o.nodes = 1
	}

	base := sim.DefaultConfig()
	base.Servers = o.nodes
	base.Clients = o.clients
	base.Keys = o.keys
	base.Profile = profile
	base.FaultTime = o.faultTime
	base.QuiesceTime = o.quiesce
	base.NewProcess = newProc

	if o.replay != 0 {
		return replay(o, base, stdout)
	}
	first, last, err := seedRange(o)
	if err != nil {
		return err
	}
	return runRange(o, base, first, last, stdout, stderr)
}

func runRange(o options, base sim.Config, first, last uint64, stdout, stderr io.Writer) error {
	var jsonOut io.Writer = io.Discard
	if o.out != "" {
		flags := os.O_CREATE | os.O_WRONLY | os.O_TRUNC
		if o.appendOut {
			flags = os.O_CREATE | os.O_WRONLY | os.O_APPEND
		}
		f, err := os.OpenFile(o.out, flags, 0o644)
		if err != nil {
			return err
		}
		defer f.Close()
		jsonOut = f
	}
	enc := json.NewEncoder(jsonOut)

	var s summary
	s.faults = map[string]int{}
	start := time.Now()
	for seed := first; seed <= last; seed++ {
		cfg := base
		cfg.Seed = seed
		r := sim.Run(cfg)
		r.System = o.system
		if err := enc.Encode(r); err != nil {
			return err
		}
		s.add(r)
		if r.Verdict != check.Ok {
			path := filepath.Join(o.outDir, fmt.Sprintf("violation-%s-%d.html", o.system, seed))
			if err := writeViolation(r, path); err != nil {
				return err
			}
			fmt.Fprintf(stderr, "seed %d: %s  (replay: quorum-sim --system %s --profile %s --nodes %d --replay %d; page: %s)\n",
				seed, r.Verdict, o.system, o.profile, o.nodes, seed, path)
		}
	}
	s.print(stdout, o, time.Since(start))
	if s.bad() {
		return errors.New("some runs were not Ok")
	}
	return nil
}

func replay(o options, cfg sim.Config, stdout io.Writer) error {
	path := o.trace
	if path == "" {
		path = filepath.Join(o.outDir, fmt.Sprintf("trace-%s-%d.txt", o.system, o.replay))
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	cfg.Seed = o.replay
	cfg.Trace = f
	r := sim.Run(cfg)
	r.System = o.system
	fmt.Fprintf(stdout, "seed %d: %s  hash %s  ops %d (%d unknown)  events %d  trace %s\n",
		r.Seed, r.Verdict, r.TraceHash, r.OpsTotal, r.Unknown, r.Events, path)
	if r.Verdict != check.Ok {
		page := filepath.Join(o.outDir, fmt.Sprintf("violation-%s-%d.html", o.system, o.replay))
		if err := writeViolation(r, page); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "visualisation: %s\n", page)
	}
	return nil
}

func writeViolation(r sim.Result, path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return r.Visualize(path)
}

func seedRange(o options) (uint64, uint64, error) {
	switch {
	case o.seeds != "":
		a, b, ok := strings.Cut(o.seeds, "-")
		if !ok {
			b = a
		}
		first, err1 := strconv.ParseUint(a, 10, 64)
		last, err2 := strconv.ParseUint(b, 10, 64)
		if err1 != nil || err2 != nil || first == 0 || last < first {
			return 0, 0, fmt.Errorf("bad --seeds %q, want A-B with 1 <= A <= B", o.seeds)
		}
		return first, last, nil
	case o.seed != 0:
		return o.seed, o.seed, nil
	default:
		return 0, 0, errors.New("give --seed N, --seeds A-B or --replay N")
	}
}

func systemNames() []string {
	names := make([]string, 0, len(toy.Systems))
	for n := range toy.Systems {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

// summary adds up a range of runs for the table printed at the end.
type summary struct {
	runs, ok, illegal, unknown, unhealed int
	ops, definite, undecided             int
	events                               uint64
	faults                               map[string]int
}

func (s *summary) add(r sim.Result) {
	s.runs++
	switch r.Verdict {
	case check.Ok:
		s.ok++
	case check.Illegal:
		s.illegal++
	default:
		s.unknown++
	}
	if !r.Healed {
		s.unhealed++
	}
	s.ops += r.OpsTotal
	s.definite += r.Definite
	s.undecided += r.Unknown
	s.events += r.Events
	for f, n := range r.Faults {
		s.faults[f] += n
	}
}

func (s *summary) bad() bool { return s.illegal > 0 || s.unknown > 0 || s.unhealed > 0 }

func (s *summary) print(w io.Writer, o options, wall time.Duration) {
	fmt.Fprintf(w, "system %s, profile %s, %d nodes, %d runs in %s (%.0f events/s)\n",
		o.system, o.profile, o.nodes, s.runs, wall.Round(time.Millisecond), float64(s.events)/wall.Seconds())
	fmt.Fprintf(w, "verdicts: Ok %d, Illegal %d, Unknown %d; not healed at end: %d\n", s.ok, s.illegal, s.unknown, s.unhealed)
	fmt.Fprintf(w, "operations: %d checked (%d definite, %d unknown outcome)\n", s.ops, s.definite, s.undecided)
	keys := make([]string, 0, len(s.faults))
	for f := range s.faults {
		keys = append(keys, f)
	}
	slices.SortFunc(keys, func(a, b string) int {
		x, _ := strconv.Atoi(a[1:])
		y, _ := strconv.Atoi(b[1:])
		return x - y
	})
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s:%d", k, s.faults[k])
	}
	fmt.Fprintf(w, "faults injected: %s\n", strings.Join(parts, " "))
}
