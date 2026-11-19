package bench

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/jsm05/quorum/client"
	"github.com/jsm05/quorum/internal/chaos"
)

// Cluster is N quorumd processes on this machine, linked directly (no
// fault proxy), for benchmarks.
type Cluster struct {
	Dir   string
	APIs  []string // HTTP addresses, node i+1 at index i
	PProf []string
	procs []*exec.Cmd
	cl    *client.Client
}

// StartCluster launches n nodes from bin with extra quorumd flags (e.g.
// --inject-peer-delay=500us, --lsm-wal=false) and waits for a leader.
func StartCluster(bin, dir string, n int, extra []string) (*Cluster, error) {
	c := &Cluster{Dir: dir}
	var peers, apis []string
	for i := 1; i <= n; i++ {
		p, err := chaos.FreePort()
		if err != nil {
			return nil, err
		}
		a, err := chaos.FreePort()
		if err != nil {
			return nil, err
		}
		pp, err := chaos.FreePort()
		if err != nil {
			return nil, err
		}
		peers = append(peers, fmt.Sprintf("%d=%s", i, p))
		apis = append(apis, fmt.Sprintf("%d=%s", i, a))
		c.APIs = append(c.APIs, a)
		c.PProf = append(c.PProf, pp)
	}
	for i := 1; i <= n; i++ {
		args := append([]string{"--id", fmt.Sprint(i), "--peers", strings.Join(peers, ","), "--api", strings.Join(apis, ","),
			"--data", filepath.Join(dir, fmt.Sprintf("node%d", i)), "--pprof", c.PProf[i-1], "--log-level", "warn"}, extra...)
		log, err := os.Create(filepath.Join(dir, fmt.Sprintf("node%d.log", i)))
		if err != nil {
			return nil, err
		}
		cmd := exec.Command(bin, args...)
		cmd.Stdout, cmd.Stderr = log, log
		if err := cmd.Start(); err != nil {
			c.Stop()
			return nil, err
		}
		c.procs = append(c.procs, cmd)
	}
	c.cl = client.New(c.APIs, client.Options{})
	if _, err := c.Leader(15 * time.Second); err != nil {
		c.Stop()
		return nil, err
	}
	return c, nil
}

// Leader waits for an agreed leader and returns its index in APIs.
func (c *Cluster) Leader(timeout time.Duration) (int, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		lead := -1
		agree := true
		for _, a := range c.APIs {
			st, err := c.cl.Status(context.Background(), a)
			if err != nil || st.Leader < 0 || (lead >= 0 && st.Leader != lead) {
				agree = false
				break
			}
			lead = st.Leader
		}
		if agree && lead > 0 {
			return lead - 1, nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return -1, fmt.Errorf("no leader within %v", timeout)
}

// Metrics fetches node i's /metrics text.
func (c *Cluster) Metrics(i int) (string, error) {
	res, err := http.Get("http://" + c.APIs[i] + "/metrics")
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	return string(b), err
}

// Profile records a CPU profile of node i for d into path.
func (c *Cluster) Profile(i int, d time.Duration, path string) error {
	res, err := http.Get(fmt.Sprintf("http://%s/debug/pprof/profile?seconds=%d", c.PProf[i], int(d.Seconds())))
	if err != nil {
		return err
	}
	defer res.Body.Close()
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(f, res.Body)
	return err
}

// Stop shuts every node down gracefully.
func (c *Cluster) Stop() {
	for _, p := range c.procs {
		p.Process.Signal(os.Interrupt)
	}
	for _, p := range c.procs {
		done := make(chan struct{})
		go func() { p.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			p.Process.Kill()
			<-done
		}
	}
}
