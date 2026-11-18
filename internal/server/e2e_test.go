package server

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jsm05/quorum/client"
	"github.com/jsm05/quorum/internal/check"
	"github.com/jsm05/quorum/internal/harness"
)

// e2eRun drives total operations from clients goroutines against a running
// cluster, calling midway once a third of them are done, and returns the
// history.
func e2eRun(t *testing.T, c *testCluster, total, clients int, midway func()) []check.Op {
	cl := client.New(c.addrs(), client.Options{Deadline: 10 * time.Second})
	rec := check.NewRecorder()
	var wlMu sync.Mutex
	wl := check.NewWorkload(rand.New(rand.NewPCG(1, 2)), 5)
	var done atomic.Int64
	var once sync.Once
	var wg sync.WaitGroup
	ctx := context.Background()
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var sess *client.Session
			for done.Load() < int64(total) {
				for sess == nil {
					s, err := cl.NewSession(ctx)
					if err == nil {
						sess = s
					}
				}
				wlMu.Lock()
				in := wl.Next(i)
				wlMu.Unlock()
				id := rec.Invoke(i, in)
				out, err := harness.Do(ctx, cl, sess, in)
				if err != nil {
					rec.Abandon(id)
					if in.Kind != check.OpGet {
						sess = nil // its last write's outcome is unknown
					}
				} else {
					rec.Complete(id, out)
					wlMu.Lock()
					wl.Observe(i, in, out)
					wlMu.Unlock()
				}
				if done.Add(1) >= int64(total/3) && midway != nil {
					once.Do(func() { go midway() })
				}
			}
		}(i)
	}
	wg.Wait()
	hist, err := rec.History()
	if err != nil {
		t.Fatal(err)
	}
	return hist
}

// T11.6: 3 nodes on localhost, 10,000 operations from 8 clients, the
// leader killed a third of the way through and restarted 2 s later:
// Porcupine says the history is linearizable.
func TestEndToEndLeaderKill(t *testing.T) {
	total := 10000
	if testing.Short() {
		total = 2000
	}
	c := startCluster(t, 3, nil)
	c.leader()
	var killed, newLeader atomic.Int64
	killDone := make(chan struct{})
	start := time.Now()
	hist := e2eRun(t, c, total, 8, func() {
		defer close(killDone)
		lead := c.leader()
		killed.Store(int64(lead))
		c.kill(lead)
		newLeader.Store(int64(c.leader()))
		time.Sleep(2 * time.Second)
		c.start(lead)
	})
	<-killDone
	elapsed := time.Since(start)
	unknown := 0
	for _, op := range hist {
		if op.Output.Unknown {
			unknown++
		}
	}
	res := check.Check(hist, 2*time.Minute)
	t.Logf("%d operations (%d unknown) in %v from 8 clients; leader %d killed, %d took over; checker %v in %v",
		len(hist), unknown, elapsed.Round(time.Millisecond), killed.Load(), newLeader.Load(), res.Verdict, res.Elapsed.Round(time.Millisecond))
	if res.Verdict != check.Ok {
		t.Fatalf("verdict %s", res.Verdict)
	}
	if len(hist) < total || killed.Load() == newLeader.Load() {
		t.Fatalf("%d operations, killed %d, new leader %d", len(hist), killed.Load(), newLeader.Load())
	}
}
