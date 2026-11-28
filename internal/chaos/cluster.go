package chaos

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jsm05/quorum/client"
	"github.com/jsm05/quorum/internal/raft"
)

// cluster is N quorumd processes whose peer links all go through Links.
type cluster struct {
	bin   string
	dir   string
	env   []string
	ids   []raft.ID
	extra []string           // more quorumd flags for every node
	peer  map[raft.ID]string // real peer listen address
	api   map[raft.ID]string
	links map[[2]raft.ID]*Link // (from, to)

	mu    sync.Mutex
	procs map[raft.ID]*proc
	cl    *client.Client
}

type proc struct {
	cmd    *exec.Cmd
	exited chan struct{}
	paused bool
}

// FreePort finds a port quorumd can bind later. It picks from 20000 to
// 32767, below Linux's ephemeral range (32768 and up): a port the kernel
// handed out for "listen on :0" could, once released, be taken by any
// outgoing connection (a client's, a proxy's) before quorumd binds it, or
// again before a killed node restarts. The first M12 campaign lost a run
// to exactly that.
//
// A port is never handed out twice by one process (until 6,000 have been),
// since the earlier one may not be bound yet when the next is picked.
func FreePort() (string, error) {
	portMu.Lock()
	defer portMu.Unlock()
	if len(portUsed) >= 6000 {
		portUsed = map[int]bool{}
	}
	for tries := 0; tries < 1000; tries++ {
		port := 20000 + portRand.IntN(12768)
		if portUsed[port] {
			continue
		}
		ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			continue // in use
		}
		ln.Close()
		portUsed[port] = true
		return ln.Addr().String(), nil
	}
	return "", fmt.Errorf("no free port in 20000-32767")
}

var (
	portMu   sync.Mutex
	portUsed = map[int]bool{}
	portRand = rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), uint64(os.Getpid())))
)

func newCluster(bin, dir string, n int, env []string) (*cluster, error) {
	c := &cluster{bin: bin, dir: dir, env: env, peer: map[raft.ID]string{}, api: map[raft.ID]string{},
		links: map[[2]raft.ID]*Link{}, procs: map[raft.ID]*proc{}}
	for i := 1; i <= n; i++ {
		id := raft.ID(i)
		c.ids = append(c.ids, id)
		var err error
		if c.peer[id], err = FreePort(); err != nil {
			return nil, err
		}
		if c.api[id], err = FreePort(); err != nil {
			return nil, err
		}
	}
	for _, from := range c.ids {
		for _, to := range c.ids {
			if from != to {
				l, err := NewLink(c.peer[to])
				if err != nil {
					c.close()
					return nil, err
				}
				c.links[[2]raft.ID{from, to}] = l
			}
		}
	}
	var addrs []string
	for _, id := range c.ids {
		addrs = append(addrs, c.api[id])
	}
	c.cl = client.New(addrs, client.Options{AttemptTimeout: 500 * time.Millisecond})
	return c, nil
}

// args gives node id its own view of the cluster: its own real peer
// address, and the proxy link for every other member.
func (c *cluster) args(id raft.ID) []string {
	var peers, apis []string
	for _, j := range c.ids {
		addr := c.peer[j]
		if j != id {
			addr = c.links[[2]raft.ID{id, j}].Addr()
		}
		peers = append(peers, fmt.Sprintf("%d=%s", j, addr))
		apis = append(apis, fmt.Sprintf("%d=%s", j, c.api[j]))
	}
	return append([]string{"--id", fmt.Sprint(int(id)), "--peers", strings.Join(peers, ","), "--api", strings.Join(apis, ","),
		"--data", filepath.Join(c.dir, fmt.Sprintf("node%d", id)), "--log-level", "info"}, c.extra...)
}

// start launches node id (again), appending to its log.
func (c *cluster) start(id raft.ID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p := c.procs[id]; p != nil {
		return fmt.Errorf("node %d is already running", id)
	}
	log, err := os.OpenFile(filepath.Join(c.dir, fmt.Sprintf("node%d.log", id)), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	cmd := exec.Command(c.bin, c.args(id)...)
	cmd.Stdout, cmd.Stderr = log, log
	cmd.Env = append(os.Environ(), c.env...)
	orphanProof(cmd)
	if err := cmd.Start(); err != nil {
		log.Close()
		return err
	}
	p := &proc{cmd: cmd, exited: make(chan struct{})}
	go func() { cmd.Wait(); log.Close(); close(p.exited) }()
	c.procs[id] = p
	return nil
}

// kill sends SIGKILL (resuming a paused process is unnecessary: SIGKILL
// works on stopped processes) and waits for the exit.
func (c *cluster) kill(id raft.ID) {
	c.mu.Lock()
	p := c.procs[id]
	delete(c.procs, id)
	c.mu.Unlock()
	if p == nil {
		return
	}
	p.cmd.Process.Kill()
	<-p.exited
}

// stop shuts a node down gracefully, or kills it after 5 s.
func (c *cluster) stop(id raft.ID) {
	c.mu.Lock()
	p := c.procs[id]
	delete(c.procs, id)
	c.mu.Unlock()
	if p == nil {
		return
	}
	if p.paused {
		resumeProcess(p.cmd.Process)
	}
	termProcess(p.cmd.Process)
	select {
	case <-p.exited:
	case <-time.After(5 * time.Second):
		p.cmd.Process.Kill()
		<-p.exited
	}
}

func (c *cluster) running(id raft.ID) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.procs[id] != nil
}

func (c *cluster) pause(id raft.ID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.procs[id]
	if p == nil || p.paused {
		return fmt.Errorf("node %d not running or already paused", id)
	}
	p.paused = true
	return pauseProcess(p.cmd.Process)
}

func (c *cluster) resume(id raft.ID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p := c.procs[id]; p != nil && p.paused {
		p.paused = false
		resumeProcess(p.cmd.Process)
	}
}

// setLinks sets every link's mode from fn.
func (c *cluster) setLinks(fn func(from, to raft.ID) (Mode, time.Duration)) {
	for k, l := range c.links {
		l.Set(fn(k[0], k[1]))
	}
}

func (c *cluster) heal() { c.setLinks(func(_, _ raft.ID) (Mode, time.Duration) { return Pass, 0 }) }

func (c *cluster) status(id raft.ID) (client.Status, error) {
	return c.cl.Status(context.Background(), c.api[id])
}

func (c *cluster) statusWithHash(id raft.ID) (client.Status, error) {
	return c.cl.StatusWithHash(context.Background(), c.api[id])
}

// leader returns the node every running, reachable node names as leader.
func (c *cluster) leader() raft.ID {
	lead := raft.None
	for _, id := range c.ids {
		if !c.running(id) {
			continue
		}
		st, err := c.status(id)
		if err != nil || st.Leader < 0 || (lead != raft.None && raft.ID(st.Leader) != lead) {
			return raft.None
		}
		lead = raft.ID(st.Leader)
	}
	return lead
}

func (c *cluster) waitLeader(timeout time.Duration) (raft.ID, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if l := c.leader(); l != raft.None {
			return l, nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return raft.None, fmt.Errorf("no leader within %v", timeout)
}

// converged waits until every node is up and reports the same commit and
// applied index and state hash (T12.4).
func (c *cluster) converged(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var last string
	for time.Now().Before(deadline) {
		var sts []client.Status
		ok := true
		for _, id := range c.ids {
			st, err := c.statusWithHash(id)
			if err != nil {
				ok, last = false, fmt.Sprintf("node %d: %v", id, err)
				break
			}
			sts = append(sts, st)
		}
		if ok {
			same := true
			for _, st := range sts {
				if st.Applied != st.Commit || st.Commit != sts[0].Commit || st.StateHash != sts[0].StateHash {
					same = false
				}
			}
			if same && sts[0].Commit > 0 {
				return nil
			}
			var parts []string
			for _, st := range sts {
				parts = append(parts, fmt.Sprintf("node %d commit %d applied %d hash %s", st.ID, st.Commit, st.Applied, st.StateHash))
			}
			sort.Strings(parts)
			last = strings.Join(parts, "; ")
		}
		time.Sleep(200 * time.Millisecond)
	}
	return fmt.Errorf("not converged after %v: %s", timeout, last)
}

func (c *cluster) close() {
	for _, id := range c.ids {
		c.stop(id)
	}
	for _, l := range c.links {
		l.Close()
	}
}
