package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jsm05/quorum/internal/api"
)

// fake is a scripted server: each request gets the next answer from its
// script (the last answer repeats), and every request is recorded.
type fake struct {
	mu      sync.Mutex
	srv     *httptest.Server
	answers []func(w http.ResponseWriter)
	got     []api.WriteRequest
	paths   []string
}

func newFake(t *testing.T, answers ...func(w http.ResponseWriter)) *fake {
	f := &fake{answers: answers}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req api.WriteRequest
		json.NewDecoder(r.Body).Decode(&req)
		f.mu.Lock()
		f.got = append(f.got, req)
		f.paths = append(f.paths, r.URL.Path)
		a := f.answers[min(len(f.got), len(f.answers))-1]
		f.mu.Unlock()
		a(w)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fake) requests() []api.WriteRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]api.WriteRequest(nil), f.got...)
}

func reply(code int, resp api.Response) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) {
		w.WriteHeader(code)
		json.NewEncoder(w).Encode(resp)
	}
}

func hang(d time.Duration) func(http.ResponseWriter) {
	return func(http.ResponseWriter) { time.Sleep(d) }
}

var ok = reply(200, api.Response{})

func fastOpts() Options {
	return Options{AttemptTimeout: 100 * time.Millisecond, Deadline: 2 * time.Second, BackoffBase: time.Millisecond, BackoffCap: 5 * time.Millisecond, Seed: 1}
}

// T11.4: a retry after a lost reply (timeout, 503) reuses the same
// (session, seq); the next write uses seq + 1.
func TestRetryReusesSessionAndSeq(t *testing.T) {
	f := newFake(t, hang(300*time.Millisecond), reply(503, api.Response{Error: api.ErrUnavailable}), ok, ok)
	c := New([]string{f.srv.URL}, fastOpts())
	s := &Session{c: c, id: 12}
	if err := s.Put(context.Background(), "k", Item{"v": N(1)}, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(context.Background(), "k", Item{"v": N(2)}, nil); err != nil {
		t.Fatal(err)
	}
	got := f.requests()
	if len(got) != 4 {
		t.Fatalf("%d requests, want 4 (3 attempts of the first write, 1 of the second)", len(got))
	}
	for i := 0; i < 3; i++ {
		if got[i].Session != 12 || got[i].Seq != 1 {
			t.Fatalf("attempt %d sent (%d, %d), want (12, 1)", i, got[i].Session, got[i].Seq)
		}
	}
	if got[3].Seq != 2 {
		t.Fatalf("second write sent seq %d, want 2", got[3].Seq)
	}
}

// T11.4: a NotLeader answer with a hint sends the retry straight to the
// hinted node, and later requests go there first.
func TestFollowsLeaderHint(t *testing.T) {
	leader := newFake(t, ok)
	follower := newFake(t, reply(421, api.Response{Error: api.ErrNotLeader, LeaderAddr: strings.TrimPrefix(leader.srv.URL, "http://")}))
	c := New([]string{follower.srv.URL, leader.srv.URL}, fastOpts())
	s := &Session{c: c, id: 1}
	for i := 0; i < 3; i++ {
		if err := s.Put(context.Background(), "k", Item{"v": N(1)}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(follower.requests()); n != 1 {
		t.Fatalf("follower got %d requests, want 1 (then the hint is remembered)", n)
	}
	if n := len(leader.requests()); n != 3 {
		t.Fatalf("leader got %d requests, want 3", n)
	}
}

// T11.4: timeouts and connection errors move to the next node.
func TestMovesOnAfterTimeout(t *testing.T) {
	slow := newFake(t, hang(300*time.Millisecond))
	good := newFake(t, ok)
	c := New([]string{slow.srv.URL, "127.0.0.1:1", good.srv.URL}, fastOpts())
	s := &Session{c: c, id: 1}
	if err := s.Put(context.Background(), "k", Item{"v": N(1)}, nil); err != nil {
		t.Fatal(err)
	}
	if len(good.requests()) != 1 {
		t.Fatal("never reached the working node")
	}
}

// T11.4: backoff is full jitter within [0, min(cap, base * 2^n)].
func TestBackoffBounds(t *testing.T) {
	c := New([]string{"x"}, Options{BackoffBase: 20 * time.Millisecond, BackoffCap: time.Second, Seed: 3})
	for n := 0; n < 12; n++ {
		ceil := min(time.Second, 20*time.Millisecond<<n)
		var max time.Duration
		for i := 0; i < 2000; i++ {
			d := c.backoff(n)
			if d < 0 || d > ceil {
				t.Fatalf("retry %d: backoff %v outside [0, %v]", n, d, ceil)
			}
			max = maxDur(max, d)
		}
		if max < ceil/2 {
			t.Fatalf("retry %d: backoff never above %v of %v: not full jitter", n, max, ceil)
		}
	}
}

func maxDur(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}

// T11.4: the deadline gives ErrUnknownOutcome, and the session is then
// discarded.
func TestDeadlineGivesUnknownOutcome(t *testing.T) {
	f := newFake(t, reply(503, api.Response{Error: api.ErrUnavailable}))
	opts := fastOpts()
	opts.Deadline = 200 * time.Millisecond
	c := New([]string{f.srv.URL}, opts)
	s := &Session{c: c, id: 5}
	start := time.Now()
	err := s.Put(context.Background(), "k", Item{"v": N(1)}, nil)
	if !errors.Is(err, ErrUnknownOutcome) {
		t.Fatalf("err = %v, want ErrUnknownOutcome", err)
	}
	if el := time.Since(start); el > time.Second {
		t.Fatalf("took %v with a 200 ms deadline", el)
	}
	if err := s.Put(context.Background(), "k", Item{"v": N(1)}, nil); !errors.Is(err, ErrSessionBroken) {
		t.Fatalf("after an unknown outcome: err = %v, want ErrSessionBroken", err)
	}
}

// Definite answers are not retried and map to the right errors.
func TestDefiniteAnswers(t *testing.T) {
	for _, tc := range []struct {
		code   int
		resp   api.Response
		want   error
		broken bool
	}{
		{409, api.Response{Error: api.ErrCondition}, ErrConditionFailed, false},
		{410, api.Response{Error: api.ErrSessionExpiry}, ErrUnknownOutcome, true},
		{400, api.Response{Error: api.ErrValidation}, nil, false},
	} {
		f := newFake(t, reply(tc.code, tc.resp))
		s := &Session{c: New([]string{f.srv.URL}, fastOpts()), id: 1}
		err := s.Put(context.Background(), "k", Item{"v": N(1)}, nil)
		var apiErr *APIError
		switch {
		case tc.want != nil && !errors.Is(err, tc.want):
			t.Fatalf("%d: err = %v, want %v", tc.code, err, tc.want)
		case tc.want == nil && !errors.As(err, &apiErr):
			t.Fatalf("%d: err = %v, want an APIError", tc.code, err)
		}
		if len(f.requests()) != 1 {
			t.Fatalf("%d: retried a definite answer", tc.code)
		}
		if s.broken != tc.broken {
			t.Fatalf("%d: broken = %v", tc.code, s.broken)
		}
	}
}
