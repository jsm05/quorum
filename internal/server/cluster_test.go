package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jsm05/quorum/client"
	"github.com/jsm05/quorum/internal/api"
	"github.com/jsm05/quorum/internal/node"
	"github.com/jsm05/quorum/internal/raft"
)

// testCluster runs n servers in this process on localhost, each with its
// own data directory, real TCP and real fsync.
type testCluster struct {
	t       *testing.T
	peers   map[raft.ID]string
	apis    map[raft.ID]string
	dirs    map[raft.ID]string
	servers map[raft.ID]*Server
	tweak   func(*Config)
}

func startCluster(t *testing.T, n int, tweak func(*Config)) *testCluster {
	c := &testCluster{t: t, peers: map[raft.ID]string{}, apis: map[raft.ID]string{}, dirs: map[raft.ID]string{},
		servers: map[raft.ID]*Server{}, tweak: tweak}
	for i := 1; i <= n; i++ {
		id := raft.ID(i)
		c.peers[id], c.apis[id], c.dirs[id] = freeAddr(t), freeAddr(t), t.TempDir()
	}
	for id := range c.peers {
		c.start(id)
	}
	t.Cleanup(c.stopAll)
	return c
}

func (c *testCluster) start(id raft.ID) {
	cfg := Config{ID: id, Peers: c.peers, APIs: c.apis, DataDir: c.dirs[id], Node: node.Config{Engine: node.EngineLSM}}
	if c.tweak != nil {
		c.tweak(&cfg)
	}
	s, err := Start(cfg)
	if err != nil {
		c.t.Fatalf("start %d: %v", id, err)
	}
	c.servers[id] = s
}

func (c *testCluster) stop(id raft.ID) {
	if s := c.servers[id]; s != nil {
		s.Close()
		delete(c.servers, id)
	}
}

// kill stops a server abruptly (connections cut, nothing drained).
func (c *testCluster) kill(id raft.ID) {
	if s := c.servers[id]; s != nil {
		s.Kill()
		delete(c.servers, id)
	}
}

func (c *testCluster) stopAll() {
	for id := range c.servers {
		c.stop(id)
	}
}

func (c *testCluster) addrs() []string {
	var out []string
	for i := 1; i <= len(c.peers); i++ {
		out = append(out, c.apis[raft.ID(i)])
	}
	return out
}

// leader waits until the running servers agree on one leader.
func (c *testCluster) leader() raft.ID {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		lead, agree := raft.None, true
		for _, s := range c.servers {
			st, err := s.status(false)
			if err != nil || st.Leader < 0 || (lead != raft.None && raft.ID(st.Leader) != lead) {
				agree = false
				break
			}
			lead = raft.ID(st.Leader)
		}
		if agree && lead != raft.None && c.servers[lead] != nil {
			return lead
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no agreed leader within 10 s")
	return raft.None
}

func post(t *testing.T, addr, path string, body any) (int, api.Response) {
	t.Helper()
	b, _ := json.Marshal(body)
	if s, ok := body.(string); ok {
		b = []byte(s)
	}
	res, err := http.Post("http://"+addr+path, "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var resp api.Response
	json.NewDecoder(res.Body).Decode(&resp)
	return res.StatusCode, resp
}

// T11.3: the HTTP contract, one status code per kind of answer.
func TestHTTPContract(t *testing.T) {
	c := startCluster(t, 3, func(cfg *Config) { cfg.RequestTimeout = 500 * time.Millisecond })
	lead := c.leader()
	la := c.apis[lead]

	code, resp := post(t, la, "/v1/RegisterSession", struct{}{})
	if code != 200 || resp.Session == 0 {
		t.Fatalf("register: %d %+v", code, resp)
	}
	sess := resp.Session
	put := func(seq uint64, cond *api.Cond) (int, api.Response) {
		return post(t, la, "/v1/PutItem", api.WriteRequest{Key: "acct", Item: api.Item{"balance": api.N(100)}, Condition: cond, Session: sess, Seq: seq})
	}
	if code, resp := put(1, &api.Cond{NotExists: "balance"}); code != 200 {
		t.Fatalf("put: %d %+v", code, resp)
	}
	if code, resp := put(2, &api.Cond{NotExists: "balance"}); code != http.StatusConflict || resp.Error != api.ErrCondition {
		t.Fatalf("conditional put on an existing item: %d %+v, want 409", code, resp)
	}
	if code, resp := put(1, nil); code != http.StatusBadRequest || resp.Error != api.ErrStale {
		t.Fatalf("stale seq: %d %+v, want 400 StaleRequest", code, resp)
	}
	for name, body := range map[string]any{
		"bad JSON":      "{not json",
		"unknown field": `{"Key":"a","Bogus":1}`,
		"bad number":    api.WriteRequest{Key: "a", Item: api.Item{"x": {N: strp("12abc")}}},
		"two types":     api.WriteRequest{Key: "a", Item: api.Item{"x": {N: strp("1"), S: strp("a")}}},
		"empty key":     api.WriteRequest{Item: api.Item{"x": api.N(1)}},
		"bad op":        api.WriteRequest{Key: "a", Condition: &api.Cond{Cmp: &api.Cmp{Attr: "x", Op: "~", Value: api.N(1)}}},
	} {
		if code, resp := post(t, la, "/v1/PutItem", body); code != http.StatusBadRequest || resp.Error != api.ErrValidation {
			t.Fatalf("%s: %d %+v, want 400 ValidationError", name, code, resp)
		}
	}
	if code, resp := post(t, la, "/v1/PutItem", api.WriteRequest{Key: "a", Item: api.Item{"x": api.N(1)}, Session: 999999, Seq: 1}); code != http.StatusGone {
		t.Fatalf("unknown session: %d %+v, want 410", code, resp)
	}
	if code, resp := post(t, la, "/v1/GetItem", api.GetRequest{Key: "acct"}); code != 200 || !resp.Found || *resp.Item["balance"].N != "100" {
		t.Fatalf("get: %d %+v", code, resp)
	}
	var follower raft.ID
	for id := range c.servers {
		if id != lead {
			follower = id
		}
	}
	code, resp = post(t, c.apis[follower], "/v1/GetItem", api.GetRequest{Key: "acct"})
	if code != http.StatusMisdirectedRequest || resp.Error != api.ErrNotLeader || resp.LeaderAddr != la {
		t.Fatalf("follower: %d %+v, want 421 with hint %s", code, resp, la)
	}

	// Leader without a majority: it accepts the write but cannot commit
	// it, so the request times out with 503 (outcome unknown).
	for id := range c.peers {
		if id != lead {
			c.stop(id)
		}
	}
	if code, resp := post(t, la, "/v1/PutItem", api.WriteRequest{Key: "z", Item: api.Item{"x": api.N(1)}}); code != http.StatusServiceUnavailable && code != http.StatusMisdirectedRequest {
		t.Fatalf("no majority: %d %+v, want 503 (or 421 once it stepped down)", code, resp)
	}
}

func strp(s string) *string { return &s }

// T11.9: when the proposal queue is full, requests get 429 at once and
// nothing piles up.
func TestThrottled(t *testing.T) {
	c := startCluster(t, 1, func(cfg *Config) { cfg.QueueSize = 2 })
	s := c.servers[c.leader()]
	unblock := make(chan struct{})
	s.post(func() { <-unblock }) // freeze the loop
	var wg sync.WaitGroup
	codes := make(chan int, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code, _ := post(t, s.Addr(), "/v1/PutItem", api.WriteRequest{Key: "k", Item: api.Item{"x": api.N(1)}})
			codes <- code
		}()
	}
	time.Sleep(300 * time.Millisecond) // let the queue fill
	close(unblock)
	wg.Wait()
	close(codes)
	seen := map[int]int{}
	for code := range codes {
		seen[code]++
	}
	if seen[http.StatusTooManyRequests] < 15 || seen[200] < 1 || seen[200]+seen[429] != 20 {
		t.Fatalf("codes %v: want most 429, a few 200", seen)
	}
	if len(s.reqs) != 0 {
		t.Fatalf("%d requests still queued", len(s.reqs))
	}
}

// T11.10: two concurrent conditional debits of 80 on a balance of 100:
// exactly one succeeds, and the balance ends at 20.
func TestConcurrentDebits(t *testing.T) {
	c := startCluster(t, 3, nil)
	c.leader()
	cl := client.New(c.addrs(), client.Options{})
	ctx := context.Background()
	s0, err := cl.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := s0.Put(ctx, "acct#1", client.Item{"balance": client.N(100)}, nil); err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 10; round++ {
		if err := s0.Put(ctx, "acct#1", client.Item{"balance": client.N(100)}, nil); err != nil {
			t.Fatal(err)
		}
		cond, _ := client.ParseCondition("balance >= 80")
		results := make(chan error, 2)
		for i := 0; i < 2; i++ {
			go func() {
				s, err := cl.NewSession(ctx)
				if err != nil {
					results <- err
					return
				}
				_, err = s.Update(ctx, "acct#1", client.Update{Add: map[string]client.AttrValue{"balance": client.N(-80)}}, cond)
				results <- err
			}()
		}
		var okCount, failed int
		for i := 0; i < 2; i++ {
			switch err := <-results; {
			case err == nil:
				okCount++
			case errors.Is(err, client.ErrConditionFailed):
				failed++
			default:
				t.Fatal(err)
			}
		}
		item, _, err := cl.Get(ctx, "acct#1")
		if err != nil {
			t.Fatal(err)
		}
		if okCount != 1 || failed != 1 || *item["balance"].N != "20" {
			t.Fatalf("round %d: %d succeeded, %d failed, balance %s", round, okCount, failed, *item["balance"].N)
		}
	}
}

// T11.12: /status agrees on the leader everywhere, and /metrics parses as
// Prometheus text with exactly one leader across the cluster.
func TestStatusAndMetrics(t *testing.T) {
	c := startCluster(t, 3, nil)
	lead := c.leader()
	cl := client.New(c.addrs(), client.Options{})
	for _, a := range c.addrs() {
		st, err := cl.StatusWithHash(context.Background(), a)
		if err != nil {
			t.Fatal(err)
		}
		if raft.ID(st.Leader) != lead || st.LeaderAddr != c.apis[lead] || len(st.StateHash) != 16 {
			t.Fatalf("%s: status %+v, leader should be %d", a, st, lead)
		}
	}
	leaders := 0.0
	for _, a := range c.addrs() {
		res, err := http.Get("http://" + a + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		vals := map[string]float64{}
		sc := bufio.NewScanner(res.Body)
		for sc.Scan() {
			line := sc.Text()
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			var name string
			var v float64
			i := strings.LastIndexByte(line, ' ')
			if i < 0 {
				t.Fatalf("%s: bad metrics line %q", a, line)
			}
			name = line[:i]
			if _, err := fmt.Sscan(line[i+1:], &v); err != nil {
				t.Fatalf("%s: bad value in %q", a, line)
			}
			vals[name] = v
		}
		res.Body.Close()
		for _, want := range []string{"quorum_raft_term", "quorum_is_leader", "quorum_raft_commit_index", `quorum_write_seconds_bucket{le="+Inf"}`} {
			if _, ok := vals[want]; !ok {
				t.Fatalf("%s: metric %s missing", a, want)
			}
		}
		leaders += vals["quorum_is_leader"]
		if vals["quorum_raft_leader"] != float64(lead) {
			t.Fatalf("%s: quorum_raft_leader %v, want %d", a, vals["quorum_raft_leader"], lead)
		}
	}
	if leaders != 1 {
		t.Fatalf("%v nodes report being leader", leaders)
	}
}

// T11.7: after shutdown the goroutine count returns to where it started.
func TestShutdownLeaksNothing(t *testing.T) {
	before := runtime.NumGoroutine()
	func() {
		c := startCluster(t, 3, nil)
		c.leader()
		hc := &http.Client{Transport: &http.Transport{}}
		cl := client.New(c.addrs(), client.Options{HTTPClient: hc})
		s, err := cl.NewSession(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 50; i++ {
			if err := s.Put(context.Background(), fmt.Sprint(i), client.Item{"v": client.N(1)}, nil); err != nil {
				t.Fatal(err)
			}
		}
		c.stopAll()
		hc.CloseIdleConnections()
	}()
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > before {
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<16)
			n := runtime.Stack(buf, true)
			t.Fatalf("%d goroutines after shutdown, %d before:\n%s", runtime.NumGoroutine(), before, buf[:n])
		}
		time.Sleep(20 * time.Millisecond)
	}
}
