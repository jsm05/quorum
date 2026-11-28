package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/jsm05/quorum/internal/api"
	"github.com/jsm05/quorum/internal/raft"
)

// nodeStatus reads a server's Raft status on its loop.
func nodeStatus(s *Server) raft.Status {
	var st raft.Status
	s.call(func() { st = s.node.Status() })
	return st
}

func (h *histogram) count() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.samples
}

// M16: a follower that falls behind handles everything that queued up in
// one batch, with one WAL write and fsync, instead of one fsync per
// AppendEntries. Before M16 each queued message cost its own fsync, so a
// follower that stalled once (a slow fsync) stayed behind for as long as the
// stall had lasted, and the cluster's tail followed it.
func TestFollowerBatchesQueuedMessages(t *testing.T) {
	c := startCluster(t, 3, nil)
	l := c.leader()
	var f raft.ID
	for id := range c.servers {
		if id != l {
			f = id
			break
		}
	}
	fs := c.servers[f]
	unblock := make(chan struct{})
	fs.post(func() { <-unblock }) // freeze the follower's loop
	before := fs.m.fsync.count()
	const n = 50
	for i := 0; i < n; i++ { // one at a time: one AppendEntries each
		code, resp := post(t, c.servers[l].Addr(), "/v1/PutItem", api.WriteRequest{Key: fmt.Sprintf("k%d", i), Item: api.Item{"x": api.N(int64(i))}})
		if code != http.StatusOK {
			t.Fatalf("write %d: %d %+v", i, code, resp)
		}
	}
	close(unblock)
	deadline := time.Now().Add(10 * time.Second)
	for nodeStatus(fs).Applied < nodeStatus(c.servers[l]).Commit {
		if time.Now().After(deadline) {
			t.Fatal("follower did not catch up")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := fs.m.fsync.count() - before; got > n/5 {
		t.Fatalf("follower did %d fsyncs to catch up on %d queued writes; want them batched (at most %d)", got, n, n/5)
	}
}

// M16: a write whose client has gone (its attempt timed out, so it will be
// retried) is not proposed when the loop gets to it, and a write that waited
// in the queue longer than MaxQueueWait is answered 503 without being
// proposed. Before M16 every stale attempt still became a log entry,
// replicated and fsynced, so under overload retries made the queue longer
// until goodput fell to zero (seen on a laptop at 512 sessions).
func TestStaleRequestsAreNotProposed(t *testing.T) {
	c := startCluster(t, 1, func(cfg *Config) { cfg.MaxQueueWait = 200 * time.Millisecond })
	s := c.servers[c.leader()]
	last := nodeStatus(s).LastIndex
	unblock := make(chan struct{})
	s.post(func() { <-unblock })

	// Ten clients that give up after 50 ms.
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			postCtx(ctx, s.Addr(), "/v1/PutItem", api.WriteRequest{Key: fmt.Sprintf("gone%d", i), Item: api.Item{"x": api.N(1)}})
		}(i)
	}
	wg.Wait()
	// Ten that wait, but sit in the queue longer than MaxQueueWait.
	codes := make(chan int, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			code, _ := post(t, s.Addr(), "/v1/PutItem", api.WriteRequest{Key: fmt.Sprintf("late%d", i), Item: api.Item{"x": api.N(1)}})
			codes <- code
		}(i)
	}
	time.Sleep(400 * time.Millisecond)
	close(unblock)
	wg.Wait()
	close(codes)
	for code := range codes {
		if code != http.StatusServiceUnavailable {
			t.Fatalf("a write that waited past MaxQueueWait got %d, want 503", code)
		}
	}
	time.Sleep(100 * time.Millisecond)
	if got := nodeStatus(s).LastIndex; got != last {
		t.Fatalf("log grew from %d to %d: stale writes were proposed", last, got)
	}
	if code, _ := post(t, s.Addr(), "/v1/PutItem", api.WriteRequest{Key: "fresh", Item: api.Item{"x": api.N(1)}}); code != http.StatusOK {
		t.Fatalf("a fresh write afterwards got %d", code)
	}
}

// postCtx sends a write with a context and ignores the answer.
func postCtx(ctx context.Context, addr, path string, body any) {
	b, _ := json.Marshal(body)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+path, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	if res, err := http.DefaultClient.Do(req); err == nil {
		res.Body.Close()
	}
}
