package sim

import (
	"fmt"
	"io"
	"time"

	"github.com/jsm05/quorum/internal/check"
)

// Config describes one simulated run.
type Config struct {
	Seed         uint64
	Servers      int
	Clients      int
	Keys         int
	Profile      Profile
	FaultTime    time.Duration // faults are injected from 0 to here
	QuiesceTime  time.Duration // then everything is healed and the run continues this long
	Net          LinkFaults    // normal network behaviour
	Client       ClientConfig
	CheckTimeout time.Duration
	NewProcess   func(id NodeID) Process
	Trace        io.Writer // optional: a line per event
}

// DefaultConfig returns the run shape from EVAL section 2.2, minus the
// system under test. Callers set Seed, Servers, Profile and NewProcess.
func DefaultConfig() Config {
	return Config{
		Servers:      3,
		Clients:      8,
		Keys:         5,
		Profile:      Profiles["mixed"],
		FaultTime:    60 * time.Second,
		QuiesceTime:  15 * time.Second,
		Net:          LinkFaults{MinDelay: time.Millisecond, MaxDelay: 10 * time.Millisecond},
		Client:       DefaultClientConfig,
		CheckTimeout: 60 * time.Second,
	}
}

// Result is the outcome of one run. It is written as one JSON line per run
// (EVAL section 2.6).
type Result struct {
	Seed      uint64         `json:"seed"`
	System    string         `json:"system"`
	Profile   string         `json:"profile"`
	Nodes     int            `json:"nodes"`
	Verdict   check.Verdict  `json:"verdict"`
	Healed    bool           `json:"healed"`
	OpsTotal  int            `json:"ops_total"`
	Definite  int            `json:"ops_definite"`
	Unknown   int            `json:"ops_unknown"`
	Faults    map[string]int `json:"faults"`
	LostDir   int            `json:"lost_dir_entries"`
	LostBytes int            `json:"lost_bytes"`
	TornFiles int            `json:"torn_files"`
	Net       NetStats       `json:"net"`
	Events    uint64         `json:"events"`
	VirtualMS int64          `json:"virtual_ms"`
	WallMS    int64          `json:"wall_ms"`
	CheckMS   int64          `json:"check_ms"`
	TraceHash string         `json:"trace_hash"`

	check check.Result
}

// Visualize writes the checker's HTML page for this run.
func (r Result) Visualize(path string) error { return r.check.Visualize(path) }

// Run executes one seeded simulation and checks its history.
//
// Shape of a run:
//
//	0 .. FaultTime              clients run, the nemesis injects faults
//	FaultTime                   the nemesis heals everything
//	FaultTime .. +QuiesceTime   clients finish what they started, nothing
//	                            new starts after (end - client deadline)
//
// Anything still in flight at the end becomes an unknown outcome.
func Run(cfg Config) Result {
	wallStart := time.Now() // wall time is only reported, never used inside the run

	w := NewWorld(cfg.Seed)
	if cfg.Trace != nil {
		w.SetTrace(cfg.Trace)
	}
	end := cfg.FaultTime + cfg.QuiesceTime

	h := NewHost(w, cfg.Servers, cfg.Net, cfg.NewProcess)
	rec := check.NewRecorder()
	wl := check.NewWorkload(w.Rand(StreamWorkload), cfg.Keys)
	h.AddClients(cfg.Clients, cfg.Client, rec, wl, end-cfg.Client.Deadline)
	nem := NewNemesis(h, cfg.Profile, cfg.FaultTime)

	h.Start()
	h.StartClients()
	nem.Start()
	w.RunUntil(end)

	hist, err := rec.History()
	if err != nil {
		panic(err)
	}
	res := check.Check(hist, cfg.CheckTimeout)

	r := Result{
		Seed:      cfg.Seed,
		Profile:   cfg.Profile.Name,
		Nodes:     cfg.Servers,
		Verdict:   res.Verdict,
		Healed:    nem.Healed(),
		OpsTotal:  len(hist),
		Faults:    map[string]int{},
		LostDir:   nem.LostDirEntries,
		LostBytes: nem.LostBytes,
		TornFiles: nem.TornFiles,
		Net:       h.net.Stats(),
		Events:    w.Events(),
		VirtualMS: end.Milliseconds(),
		CheckMS:   res.Elapsed.Milliseconds(),
		TraceHash: fmt.Sprintf("%016x", w.Hash()),
		check:     res,
	}
	for _, op := range hist {
		if op.Output.Unknown {
			r.Unknown++
		} else {
			r.Definite++
		}
	}
	for f := Fault(1); f < numFaults; f++ {
		if nem.Counts[f] > 0 {
			r.Faults[f.String()] = nem.Counts[f]
		}
	}
	r.WallMS = time.Since(wallStart).Milliseconds()
	return r
}
