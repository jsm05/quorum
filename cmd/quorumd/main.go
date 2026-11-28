// Command quorumd runs one Quorum node.
//
//	quorumd --id 1 \
//	  --peers 1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103 \
//	  --api   1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 \
//	  --data  data/node1
//
// SIGINT or SIGTERM shuts it down gracefully.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/jsm05/quorum/internal/node"
	"github.com/jsm05/quorum/internal/raft"
	"github.com/jsm05/quorum/internal/server"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "quorumd:", err)
		os.Exit(1)
	}
}

// parseMembers parses "1=host:port,2=host:port".
func parseMembers(s string) (map[raft.ID]string, error) {
	out := map[raft.ID]string{}
	for _, part := range strings.Split(s, ",") {
		id, addr, ok := strings.Cut(strings.TrimSpace(part), "=")
		n, err := strconv.Atoi(id)
		if !ok || err != nil || n < 0 || addr == "" {
			return nil, fmt.Errorf("bad member %q (want id=host:port)", part)
		}
		out[raft.ID(n)] = addr
	}
	return out, nil
}

func run(args []string) error {
	fs := flag.NewFlagSet("quorumd", flag.ContinueOnError)
	id := fs.Int("id", 1, "this node's id")
	peers := fs.String("peers", "1=127.0.0.1:7101", "peer (Raft) addresses of every member: id=host:port,...")
	apis := fs.String("api", "1=127.0.0.1:7001", "HTTP addresses of every member: id=host:port,...")
	data := fs.String("data", "data/node1", "data directory")
	engine := fs.String("engine", node.EngineLSM, "state machine: lsm or mem")
	level := fs.String("log-level", "info", "debug, info, warn or error")
	peerDelay := fs.Duration("inject-peer-delay", 0, "add this delay to every outgoing peer message (benchmark config D: 500us)")
	noPeerBatch := fs.Bool("no-peer-batch", false, "do not batch peer messages on the loop (ablation of M16)")
	maxQueueWait := fs.Duration("max-queue-wait", 0, "answer 503 without proposing a request that waited this long (0: 1s; negative: never)")
	fsyncDelay := fs.Duration("inject-fsync-delay", 0, "add this delay to every fsync, a slow disk for benchmarks (never in production)")
	batchCap := fs.Int("batch-cap", 256, "max client requests per loop turn and fsync (1 turns group commit off: ablation A1)")
	sendFirst := fs.Bool("send-before-fsync", true, "leader sends AppendEntries before its own fsync (ablation A2)")
	lazyCommit := fs.Bool("lazy-commit", true, "do not fsync a Ready that only raises the commit index (optimisation A4)")
	lazySnap := fs.Bool("lazy-snapshot", true, "serialise snapshot data only when a follower needs it (optimisation A6)")
	stepCompaction := fs.Bool("step-compaction", true, "compact a bounded step at a time between loop turns instead of whole compactions inside a write (optimisation A5)")
	lsmWAL := fs.Bool("lsm-wal", false, "LSM engine writes its own WAL (default false, optimisation A3: the Raft log is the only WAL)")
	snapEvery := fs.Uint64("snapshot-threshold", 0, "checkpoint and cut the log every N entries (0: default 10,000)")
	pprofAddr := fs.String("pprof", "", "serve net/http/pprof on this address, e.g. 127.0.0.1:6060")
	if err := fs.Parse(args); err != nil {
		return err
	}
	p, err := parseMembers(*peers)
	if err != nil {
		return err
	}
	a, err := parseMembers(*apis)
	if err != nil {
		return err
	}
	if _, ok := p[raft.ID(*id)]; !ok {
		return fmt.Errorf("--id %d is not in --peers", *id)
	}
	for i := range p {
		if _, ok := a[i]; !ok {
			return fmt.Errorf("member %d has a peer address but no --api address", i)
		}
	}
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(*level)); err != nil {
		return err
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lvl}))

	if *pprofAddr != "" {
		go func() { log.Error("pprof", "err", http.ListenAndServe(*pprofAddr, nil)) }()
	}
	nc := node.Config{Engine: *engine, SendBeforeFsync: *sendFirst, LazyCommit: *lazyCommit, LazySnapshot: *lazySnap, SnapshotThreshold: *snapEvery}
	nc.LSM.DisableWAL = !*lsmWAL
	nc.LSM.ManualMaintenance = *stepCompaction
	s, err := server.Start(server.Config{ID: raft.ID(*id), Peers: p, APIs: a, DataDir: *data,
		Node: nc, Logger: log, MaxBatch: *batchCap, PeerDelay: *peerDelay, FsyncDelay: *fsyncDelay,
		NoPeerBatch: *noPeerBatch, MaxQueueWait: *maxQueueWait})
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
	log.Info("shutting down")
	return s.Close()
}
