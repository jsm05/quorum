// Command quorum-sim runs seeded simulations and checks each run for
// linearizability.
//
//	quorum-sim --system toy-pb --profile mixed --seeds 1-200
//	quorum-sim --system toy-pb --profile mixed --replay 17
//	quorum-sim --system raft --profile election --nodes 5 --seeds 1-1000
//	quorum-sim --system raft-kv --profile mixed --nodes 3 --seeds 1-1000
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
	"github.com/jsm05/quorum/internal/raftsim"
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
	propose            time.Duration
	engine             string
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
	fs.StringVar(&o.engine, "engine", "mem", "raft-kv only: state machine, mem or lsm (the full stack, M10)")
	fs.DurationVar(&o.propose, "propose-every", 0, "raft only: propose a command to the leader at random intervals up to this long (0 = no load)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	profile, ok := sim.Profiles[o.profile]
	if !ok && !(o.profile == "headline" && o.system == "raft-kv") {
		return fmt.Errorf("unknown profile %q (have %s, and headline for raft-kv)", o.profile, strings.Join(sim.ProfileNames(), ", "))
	}
	if o.engine != "mem" && o.engine != "lsm" {
		return fmt.Errorf("unknown engine %q (have mem, lsm)", o.engine)
	}
	exec, err := newRunner(o, profile)
	if err != nil {
		return err
	}
	if o.replay != 0 {
		return replay(o, exec, stdout)
	}
	first, last, err := seedRange(o)
	if err != nil {
		return err
	}
	return runRange(o, exec, first, last, stdout, stderr)
}

// outcome is what the CLI needs from one run, whatever the system.
type outcome struct {
	line      any // written as one JSON line
	verdict   check.Verdict
	violation string
	healed    bool
	ops       int
	definite  int
	unknown   int
	events    uint64
	hash      string
	faults    map[string]int
	visualize func(path string) error // nil if the system has no history to draw
}

type runner func(seed uint64, trace io.Writer) outcome

func newRunner(o options, profile sim.Profile) (runner, error) {
	if o.system == "raft" || o.system == "raft-kv" {
		return func(seed uint64, trace io.Writer) outcome {
			cfg := raftsim.DefaultConfig()
			if o.system == "raft-kv" {
				cfg = raftsim.KVConfig()
				cfg.Clients = o.clients
				cfg.Keys = o.keys
			}
			cfg.Seed = seed
			cfg.Servers = o.nodes
			cfg.Profile = profile
			switch o.profile {
			case "snapshot-heavy":
				raftsim.SnapshotHeavy(&cfg)
			case "headline":
				cfg = raftsim.HeadlineConfig(seed) // profile and size chosen by the seed (EVAL 2.2)
			}
			if o.engine == "lsm" {
				raftsim.FullStack(&cfg)
			}
			cfg.FaultTime = o.faultTime
			cfg.QuiesceTime = o.quiesce
			cfg.ProposeEvery = o.propose
			cfg.Trace = trace
			r := raftsim.Execute(cfg)
			r.System = o.system
			out := outcome{
				line: r, verdict: r.Verdict, violation: r.Violation, healed: r.Healed,
				ops: r.Committed, definite: r.Committed, events: r.Events, hash: r.TraceHash, faults: r.Faults,
			}
			if o.system == "raft-kv" {
				out.ops, out.definite, out.unknown = r.OpsTotal, r.Definite, r.Unknown
				if r.History() != nil {
					out.visualize = r.Visualize
				}
			}
			return out
		}, nil
	}
	newProc, ok := toy.Systems[o.system]
	if !ok {
		return nil, fmt.Errorf("unknown system %q (have %s)", o.system, strings.Join(systemNames(), ", "))
	}
	nodes := o.nodes
	if o.system == "toy-single" {
		nodes = 1
	}
	return func(seed uint64, trace io.Writer) outcome {
		cfg := sim.DefaultConfig()
		cfg.Seed = seed
		cfg.Servers = nodes
		cfg.Clients = o.clients
		cfg.Keys = o.keys
		cfg.Profile = profile
		cfg.FaultTime = o.faultTime
		cfg.QuiesceTime = o.quiesce
		cfg.NewProcess = newProc
		cfg.Trace = trace
		r := sim.Run(cfg)
		r.System = o.system
		return outcome{
			line: r, verdict: r.Verdict, healed: r.Healed, ops: r.OpsTotal, definite: r.Definite,
			unknown: r.Unknown, events: r.Events, hash: r.TraceHash, faults: r.Faults, visualize: r.Visualize,
		}
	}, nil
}

func runRange(o options, exec runner, first, last uint64, stdout, stderr io.Writer) error {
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
		r := exec(seed, nil)
		if err := enc.Encode(r.line); err != nil {
			return err
		}
		s.add(r)
		if r.verdict != check.Ok {
			page := ""
			if r.visualize != nil {
				page = filepath.Join(o.outDir, fmt.Sprintf("violation-%s-%d.html", o.system, seed))
				if err := writeViolation(r.visualize, page); err != nil {
					return err
				}
			}
			fmt.Fprintf(stderr, "seed %d: %s %s (replay: quorum-sim --system %s --profile %s --nodes %d --replay %d) %s\n",
				seed, r.verdict, r.violation, o.system, o.profile, o.nodes, seed, page)
		}
	}
	s.print(stdout, o, time.Since(start))
	if s.bad() {
		return errors.New("some runs were not Ok")
	}
	return nil
}

func replay(o options, exec runner, stdout io.Writer) error {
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

	r := exec(o.replay, f)
	fmt.Fprintf(stdout, "seed %d: %s  hash %s  ops %d (%d unknown)  events %d  trace %s\n",
		o.replay, r.verdict, r.hash, r.ops, r.unknown, r.events, path)
	if r.violation != "" {
		fmt.Fprintf(stdout, "violation: %s\n", r.violation)
	}
	if r.verdict != check.Ok && r.visualize != nil {
		page := filepath.Join(o.outDir, fmt.Sprintf("violation-%s-%d.html", o.system, o.replay))
		if err := writeViolation(r.visualize, page); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "visualisation: %s\n", page)
	}
	return nil
}

func writeViolation(visualize func(string) error, path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return visualize(path)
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
	names := []string{"raft", "raft-kv"}
	for n := range toy.Systems {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

// summary adds up a range of runs for the table printed at the end.
type summary struct {
	runs, ok, illegal, unknown, stuck, unhealed int
	ops, definite, undecided                    int
	events                                      uint64
	faults                                      map[string]int
}

func (s *summary) add(r outcome) {
	s.runs++
	switch r.verdict {
	case check.Ok:
		s.ok++
	case check.Illegal:
		s.illegal++
	case raftsim.Stuck:
		s.stuck++
	default:
		s.unknown++
	}
	if !r.healed {
		s.unhealed++
	}
	s.ops += r.ops
	s.definite += r.definite
	s.undecided += r.unknown
	s.events += r.events
	for f, n := range r.faults {
		s.faults[f] += n
	}
}

func (s *summary) bad() bool { return s.illegal > 0 || s.unknown > 0 || s.stuck > 0 || s.unhealed > 0 }

func (s *summary) print(w io.Writer, o options, wall time.Duration) {
	fmt.Fprintf(w, "system %s, profile %s, %d nodes, %d runs in %s (%.0f events/s)\n",
		o.system, o.profile, o.nodes, s.runs, wall.Round(time.Millisecond), float64(s.events)/wall.Seconds())
	fmt.Fprintf(w, "verdicts: Ok %d, Illegal %d, Unknown %d, Stuck %d; not healed at end: %d\n", s.ok, s.illegal, s.unknown, s.stuck, s.unhealed)
	if o.system == "raft" {
		fmt.Fprintf(w, "entries committed: %d\n", s.ops)
	} else {
		fmt.Fprintf(w, "operations: %d checked (%d definite, %d unknown outcome)\n", s.ops, s.definite, s.undecided)
	}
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
