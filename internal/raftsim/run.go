// Package raftsim runs real Raft nodes (internal/node) inside the
// deterministic simulator and checks Raft's safety properties after every
// single event.
//
// It is the Raft-level harness for M3 and M4. Linearizability of client
// operations is checked by internal/sim once the key-value layer exists (M5).
package raftsim

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/jsm05/quorum/internal/check"
	"github.com/jsm05/quorum/internal/lsm"
	"github.com/jsm05/quorum/internal/node"
	"github.com/jsm05/quorum/internal/raft"
	"github.com/jsm05/quorum/internal/sim"
)

// Stuck is the verdict for a run that stayed safe but failed a liveness
// check after the final heal.
const Stuck check.Verdict = "Stuck"

// Config describes one run.
type Config struct {
	Seed        uint64
	Servers     int
	Profile     sim.Profile
	FaultTime   time.Duration
	QuiesceTime time.Duration
	Net         sim.LinkFaults
	Node        node.Config // template; ID and Peers are filled in per node

	// ProposeEvery, if set, makes a load generator propose a new command to
	// whichever node thinks it leads, at random intervals up to this long.
	ProposeEvery time.Duration

	// CheckPersistOrder turns on T3.14: every message a node sends must be
	// backed by hard state that is already durable. Off for planted-bug
	// runs, so they are caught by the black-box invariants instead.
	CheckPersistOrder bool

	// Clients, if above zero, run key-value clients (M5) whose history is
	// checked for linearizability with Porcupine and the log witness.
	Clients      int
	Keys         int
	Client       ClientConfig
	CheckTimeout time.Duration
	// ReadsThroughLog sends reads through the log as commands (M5) instead
	// of serving them with ReadIndex (M6).
	ReadsThroughLog bool
	// ClientScript, if set, gives each client a fixed list of operations
	// instead of the random workload (scripted tests).
	ClientScript [][]check.Input

	// LeaderWithin is the liveness deadline after the final heal.
	LeaderWithin time.Duration
	// ConvergeWithin is the convergence deadline after the final heal (M4).
	ConvergeWithin time.Duration

	// Script, if set, is called before the run starts, to schedule scripted
	// actions on the world (used by tests).
	Script func(r *Run)

	Trace io.Writer
}

// DefaultConfig is the M3 election run: 3 nodes, 60 s of faults, 15 s quiet.
func DefaultConfig() Config {
	return Config{
		Servers:        3,
		Profile:        sim.Profiles["election"],
		FaultTime:      60 * time.Second,
		QuiesceTime:    15 * time.Second,
		Net:            sim.LinkFaults{MinDelay: time.Millisecond, MaxDelay: 10 * time.Millisecond},
		LeaderWithin:   5 * time.Second,
		ConvergeWithin: 15 * time.Second,
		Keys:           5,
		Client:         DefaultClientConfig,
		CheckTimeout:   60 * time.Second,
		Node:           node.Config{SnapshotThreshold: 500, TrailingEntries: 50},
	}
}

// SnapshotHeavy sets the tiny thresholds of the snapshot-heavy profile
// (TEST_SPEC section 3): snapshots every 50 entries with 10 trailing, 256
// byte chunks and 4 KiB WAL segments, so snapshots, InstallSnapshot and WAL
// rotation happen all the time.
func SnapshotHeavy(cfg *Config) {
	cfg.Profile = sim.Profiles["snapshot-heavy"]
	cfg.Node.SnapshotThreshold = 50
	cfg.Node.TrailingEntries = 10
	cfg.Node.SnapshotChunk = 256
	cfg.Node.WAL.SegmentSize = 4096
}

// HeadlineConfig is the run for seed s in the headline profile (EVAL 2.2):
// s mod 10 picks the fault profile (0-6 mixed, 7 crash-heavy, 8
// partition-heavy, 9 snapshot-heavy); (s div 10) mod 5 picks the cluster
// size (0-2: 3 nodes, 3-4: 5 nodes).
func HeadlineConfig(s uint64) Config {
	cfg := KVConfig()
	cfg.Seed = s
	switch s % 10 {
	case 7:
		cfg.Profile = sim.Profiles["crash-heavy"]
	case 8:
		cfg.Profile = sim.Profiles["partition-heavy"]
	case 9:
		SnapshotHeavy(&cfg)
	}
	cfg.Servers = 3
	if (s/10)%5 >= 3 {
		cfg.Servers = 5
	}
	return cfg
}

// FullStack puts the LSM engine under every node (M10), with tiny sizes so
// that flushes, compactions and level changes happen all the time: 4 KiB
// memtables, L0 compaction at 2 tables, 2 KiB L1, 2 KiB output tables.
func FullStack(cfg *Config) {
	cfg.Node.Engine = node.EngineLSM
	cfg.Node.LazyCommit = true      // A4 (M13)
	cfg.Node.SendBeforeFsync = true // A2
	cfg.Node.LazySnapshot = true    // A6
	// Tiny chunks, so every snapshot transfer is many chunks and the
	// network's loss, duplication and reordering hit the window (M15).
	cfg.Node.SnapshotChunk = 64
	cfg.Node.LSM = lsm.Options{MemtableSize: 4096, L0CompactionTrigger: 2, BaseLevelSize: 2048, TableSize: 2048,
		DisableWAL: true, ManualMaintenance: true} // A3, A5
}

// KVConfig is the M5 run: profile mixed, 8 clients on 5 keys.
func KVConfig() Config {
	cfg := DefaultConfig()
	cfg.Profile = sim.Profiles["mixed"]
	cfg.Clients = 8
	return cfg
}

// Result is the outcome of one run, written as one JSON line.
type Result struct {
	Seed   uint64 `json:"seed"`
	System string `json:"system"`
	Engine string `json:"engine,omitempty"`
	// LSM work on the nodes running at the end, counted since each one's
	// last start (a lower bound for the run).
	LSMFlushes     int            `json:"lsm_flushes,omitempty"`
	LSMCompactions int            `json:"lsm_compactions,omitempty"`
	Profile        string         `json:"profile"`
	Nodes          int            `json:"nodes"`
	Verdict        check.Verdict  `json:"verdict"`
	Violation      string         `json:"violation,omitempty"`
	Healed         bool           `json:"healed"`
	LeaderChanges  int            `json:"leader_changes"`
	MaxTerm        uint64         `json:"max_term"`
	FirstLeaderMS  int64          `json:"first_leader_ms"`
	Proposed       int            `json:"proposed"`
	Committed      int            `json:"committed"`
	OpsTotal       int            `json:"ops_total,omitempty"`
	Definite       int            `json:"ops_definite,omitempty"`
	Unknown        int            `json:"ops_unknown,omitempty"`
	ByKind         map[string]int `json:"ops_by_kind,omitempty"`
	CondOK         int            `json:"cond_ok,omitempty"`
	CondFailed     int            `json:"cond_failed,omitempty"`
	Sessions       int            `json:"sessions,omitempty"`
	CheckMS        int64          `json:"check_ms,omitempty"`
	Snapshots      int            `json:"snapshots"`
	Restores       int            `json:"restores"`
	Installs       int            `json:"installs"`
	MaxLogLen      uint64         `json:"max_log_len"`
	Faults         map[string]int `json:"faults"`
	LostDir        int            `json:"lost_dir_entries"`
	LostBytes      int            `json:"lost_bytes"`
	TornFiles      int            `json:"torn_files"`
	Net            sim.NetStats   `json:"net"`
	Events         uint64         `json:"events"`
	VirtualMS      int64          `json:"virtual_ms"`
	WallMS         int64          `json:"wall_ms"`
	TraceHash      string         `json:"trace_hash"`

	Final []raft.Status `json:"-"` // every node's status at the end (down nodes: zero)

	check   *check.Result
	history []check.Op
}

// Visualize writes the checker's page for this run's history.
func (r Result) Visualize(path string) error {
	if r.check == nil {
		return fmt.Errorf("raftsim: run %d had no client history", r.Seed)
	}
	return r.check.Visualize(path)
}

// History returns the client history (nil without clients).
func (r Result) History() []check.Op { return r.history }

// Run is one simulation in progress. Scripts get it to schedule actions.
type Run struct {
	Cfg       Config
	World     *sim.World
	Host      *sim.Host
	inv       *invariants
	kv        *kvState
	kvHistory []check.Op
	ids       []raft.ID
	procs     []*proc // current process per server (replaced on restart)
	load      *loadGen
}

// Node returns the running node on server id, or nil if it is down.
func (r *Run) Node(id raft.ID) *node.Node {
	if !r.Host.Up(sim.NodeID(id)) || r.procs[id] == nil {
		return nil
	}
	return r.procs[id].n
}

// Leader returns a node that currently thinks it leads, or raft.None.
func (r *Run) Leader() raft.ID {
	for _, id := range r.ids {
		if n := r.Node(id); n != nil && n.Status().Role == raft.Leader {
			return id
		}
	}
	return raft.None
}

// Execute runs one seeded simulation.
func Execute(cfg Config) (res Result) {
	wallStart := time.Now() // reported only, never used inside the run
	r := newRun(cfg)
	end := cfg.FaultTime + cfg.QuiesceTime
	nem := sim.NewNemesis(r.Host, cfg.Profile, cfg.FaultTime)

	defer func() {
		// An assertion inside Raft (an invariant it checks on itself) panics.
		// That is a safety violation, not a harness crash.
		if p := recover(); p != nil {
			r.inv.fail(fmt.Sprintf("panic: %v", p))
		}
		res = r.result(nem, end)
		res.WallMS = time.Since(wallStart).Milliseconds()
	}()

	r.Host.Start()
	nem.Start()
	if r.load != nil {
		r.load.start()
	}
	if cfg.Clients > 0 {
		r.startClients()
	}
	if cfg.Script != nil {
		cfg.Script(r)
	}
	r.World.RunUntil(end)
	r.inv.finish(r, end)
	if r.kv != nil && r.inv.violation == "" {
		r.checkClients()
	}
	return res
}

// checkClients runs Porcupine and the log witness on the client history.
func (r *Run) checkClients() {
	k := r.kv
	hist, err := k.rec.History()
	if err != nil {
		panic(err)
	}
	r.kvHistory = hist
	if msg := k.witness(r.inv.canon); msg != "" {
		r.inv.fail(msg)
	}
	k.result = check.Check(hist, r.Cfg.CheckTimeout)
	switch k.result.Verdict {
	case check.Illegal:
		r.inv.fail("linearizability: Porcupine found no valid order for the client history")
	case check.Unknown:
		r.inv.unknown = true
	}
	if len(k.unexpected) > 0 && r.inv.violation == "" {
		r.inv.fail("harness: " + k.unexpected[0])
	}
}

func newRun(cfg Config) *Run {
	w := sim.NewWorld(cfg.Seed)
	if cfg.Trace != nil {
		w.SetTrace(cfg.Trace)
	}
	r := &Run{Cfg: cfg, World: w, procs: make([]*proc, cfg.Servers)}
	for i := 0; i < cfg.Servers; i++ {
		r.ids = append(r.ids, raft.ID(i))
	}
	r.Host = sim.NewHost(w, cfg.Servers, cfg.Net, func(id sim.NodeID) sim.Process {
		p := &proc{run: r, id: raft.ID(id)}
		r.procs[id] = p
		return p
	})
	r.Host.OnClientMessage = r.deliverToClient
	r.inv = newInvariants(r)
	w.SetAfterEvent(r.inv.afterEvent)
	if cfg.ProposeEvery > 0 {
		r.load = &loadGen{run: r, rng: w.Rand(sim.StreamClients)}
	}
	return r
}

func (r *Run) result(nem *sim.Nemesis, end time.Duration) Result {
	res := Result{
		Engine:        r.Cfg.Node.Engine,
		Seed:          r.Cfg.Seed,
		System:        "raft",
		Profile:       r.Cfg.Profile.Name,
		Nodes:         r.Cfg.Servers,
		Verdict:       check.Ok,
		Violation:     r.inv.violation,
		Healed:        nem.Healed(),
		LeaderChanges: r.inv.leaderChanges,
		MaxTerm:       r.inv.maxTerm,
		FirstLeaderMS: -1,
		Committed:     len(r.inv.canon),
		Snapshots:     r.inv.snapshots,
		Restores:      r.inv.restores,
		Installs:      r.inv.installs,
		MaxLogLen:     r.inv.maxLogLen,
		Faults:        map[string]int{},
		LostDir:       nem.LostDirEntries,
		LostBytes:     nem.LostBytes,
		TornFiles:     nem.TornFiles,
		Net:           r.Host.Network().Stats(),
		Events:        r.World.Events(),
		VirtualMS:     end.Milliseconds(),
		TraceHash:     fmt.Sprintf("%016x", r.World.Hash()),
	}
	if r.inv.firstLeader >= 0 {
		res.FirstLeaderMS = r.inv.firstLeader.Milliseconds()
	}
	if r.load != nil {
		res.Proposed = r.load.proposed
	}
	for _, id := range r.ids {
		if n := r.Node(id); n != nil {
			if e, ok := n.SM().(interface{ EngineMetrics() lsm.Metrics }); ok {
				m := e.EngineMetrics()
				res.LSMFlushes += m.Flushes
				res.LSMCompactions += m.Compactions
			}
		}
	}
	if k := r.kv; k != nil {
		res.history = r.kvHistory
		res.check = &k.result
		res.CheckMS = k.result.Elapsed.Milliseconds()
		res.Sessions = k.registrations
		res.ByKind = map[string]int{}
		for _, op := range r.kvHistory {
			res.OpsTotal++
			if op.Output.Unknown {
				res.Unknown++
				continue
			}
			res.Definite++
			res.ByKind[op.Input.Kind.String()]++
			switch op.Input.Kind {
			case check.OpPutIfAbsent, check.OpCas, check.OpDebit, check.OpDeleteIfExists:
				if op.Output.OK {
					res.CondOK++
				} else {
					res.CondFailed++
				}
			}
		}
	}
	switch {
	case r.inv.violation != "":
		res.Verdict = check.Illegal
	case r.inv.unknown:
		res.Verdict = check.Unknown
		res.Violation = "checker ran out of time"
	case r.inv.stuck != "":
		res.Verdict = Stuck
		res.Violation = r.inv.stuck
	}
	for f := sim.FCrashPoint; f <= sim.FClockDrift; f++ {
		if n := nem.Counts[f]; n > 0 {
			res.Faults[f.String()] = n
		}
	}
	for _, id := range r.ids {
		var st raft.Status
		if n := r.Node(id); n != nil {
			st = n.Status()
		}
		res.Final = append(res.Final, st)
	}
	return res
}

// proc adapts a node.Node to the simulator's Process interface.
type proc struct {
	run *Run
	id  raft.ID
	n   *node.Node
	env sim.Env
}

func (p *proc) Start(env sim.Env) {
	p.env = env
	cfg := p.run.Cfg.Node
	cfg.ID = p.id
	cfg.Peers = slices.Clone(p.run.ids)
	n, err := node.Start(cfg, &simEnv{Env: env, p: p}, p.run.inv)
	if errors.Is(err, node.ErrLogGap) || errors.Is(err, node.ErrBadSnapshot) {
		p.run.inv.fail(fmt.Sprintf("INV-12: node %d cannot start: %v", p.id, err))
		return
	}
	if err != nil {
		env.Logf("start failed: %v", err) // e.g. the disk crashed again during start
		return
	}
	p.n = n
}

func (p *proc) Receive(from sim.NodeID, payload any) {
	switch m := payload.(type) {
	case raft.Message:
		if p.n != nil {
			p.n.Receive(m)
		}
	case KVRequest:
		p.handleClient(from, m)
	}
}

func (p *proc) IsLeader() bool { return p.n != nil && p.n.Status().Role == raft.Leader }

// simEnv adapts sim.Env to node.Env and lets the invariant checker see
// every message a node sends.
type simEnv struct {
	sim.Env
	p *proc
}

func (e *simEnv) Send(to raft.ID, m raft.Message) {
	e.p.run.inv.onSend(e.p, m)
	e.Env.Send(sim.NodeID(to), m)
}

// loadGen proposes commands to the current leader (M4). Each command is a
// unique counter, so the checker can tell commands apart.
type loadGen struct {
	run      *Run
	rng      interface{ Int64N(int64) int64 }
	next     int
	proposed int
}

func (l *loadGen) start() { l.schedule() }

func (l *loadGen) schedule() {
	cfg := l.run.Cfg
	if l.run.World.Now() >= cfg.FaultTime+cfg.QuiesceTime/2 {
		return // stop early so the cluster can converge before the end
	}
	d := time.Duration(1 + l.rng.Int64N(int64(cfg.ProposeEvery)))
	l.run.World.After(d, "propose", 0, 0, func() {
		if id := l.run.Leader(); id != raft.None {
			l.next++
			if l.run.Node(id).Propose([]byte(fmt.Sprintf("cmd-%d", l.next)), nil) == nil {
				l.proposed++
			}
		}
		l.schedule()
	})
}
