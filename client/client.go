// Package client is Quorum's Go client.
//
// Writes go through sessions (DESIGN 8.6, thesis 6.3): each write carries
// (session, seq), and a retry reuses the same pair, so the server applies
// it at most once and a retry after a lost reply gets the original answer.
// One write at a time per session; use several sessions for concurrency.
//
// The client sends to the node it believes leads, follows NotLeader hints,
// moves to the next node on timeouts and connection errors, and backs off
// with full jitter between attempts. If the overall deadline passes, a
// write returns ErrUnknownOutcome and its session is discarded: the write
// may or may not have been applied, and the client never pretends to know.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/jsm05/quorum/internal/api"
)

// Types shared with the server's HTTP API.
type (
	Item      = api.Item
	AttrValue = api.AttrValue
	Cond      = api.Cond
	CmpCond   = api.Cmp
	Update    = api.Update
	Status    = api.Status
)

// S, N and Bool build attribute values.
func S(s string) AttrValue  { return api.S(s) }
func N(n int64) AttrValue   { return api.N(n) }
func Bool(b bool) AttrValue { return api.Bool(b) }

var (
	// ErrUnknownOutcome: the deadline passed before a definite answer. The
	// write may or may not have been applied. The session is discarded.
	ErrUnknownOutcome = errors.New("client: outcome unknown (deadline passed); the write may or may not have been applied")
	// ErrDeadline: a read found no leader before the deadline.
	ErrDeadline = errors.New("client: deadline passed")
	// ErrConditionFailed: the write's condition did not hold; nothing changed.
	ErrConditionFailed = errors.New("client: condition failed")
	// ErrSessionExpired: the server no longer knows the session; nothing
	// changed. The session is discarded.
	ErrSessionExpired = errors.New("client: session expired")
	// ErrSessionBroken: the session was discarded after an unknown outcome
	// or an expiry. Open a new one.
	ErrSessionBroken = errors.New("client: session discarded; open a new one")
)

// APIError is a definite error answer from the server (validation, stale).
type APIError struct {
	Status  int
	Code    string
	Message string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("client: %s (%d): %s", e.Code, e.Status, e.Message)
}

// Options tunes the client. Zero values mean the defaults in brackets.
type Options struct {
	AttemptTimeout time.Duration // one HTTP attempt [1s]
	Deadline       time.Duration // a whole operation, retries included [10s]
	BackoffBase    time.Duration // [20ms]
	BackoffCap     time.Duration // [1s]
	HTTPClient     *http.Client
	Seed           uint64 // jitter randomness [time-based]

	// Spread starts every request at a random node instead of the believed
	// leader (hints are still followed). Slower; the chaos workload uses it
	// so that requests also reach nodes that wrongly believe they lead.
	Spread bool
}

// Client talks to a cluster. Safe for use from many goroutines.
type Client struct {
	addrs []string
	opts  Options
	http  *http.Client

	mu     sync.Mutex
	leader string // the node we believe leads
	rng    *rand.Rand
}

// New returns a client for the nodes at addrs ("host:port" or URLs).
func New(addrs []string, opts Options) *Client {
	if opts.AttemptTimeout <= 0 {
		opts.AttemptTimeout = time.Second
	}
	if opts.Deadline <= 0 {
		opts.Deadline = 10 * time.Second
	}
	if opts.BackoffBase <= 0 {
		opts.BackoffBase = 20 * time.Millisecond
	}
	if opts.BackoffCap <= 0 {
		opts.BackoffCap = time.Second
	}
	if opts.Seed == 0 {
		opts.Seed = uint64(time.Now().UnixNano())
	}
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64}}
	}
	c := &Client{opts: opts, http: hc, rng: rand.New(rand.NewPCG(opts.Seed, 7))}
	for _, a := range addrs {
		c.addrs = append(c.addrs, normalize(a))
	}
	if len(c.addrs) > 0 {
		c.leader = c.addrs[0]
	}
	return c
}

func normalize(a string) string {
	if !strings.Contains(a, "://") {
		a = "http://" + a
	}
	return strings.TrimSuffix(a, "/")
}

func (c *Client) target() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leader
}

func (c *Client) setTarget(a string) {
	c.mu.Lock()
	c.leader = a
	c.mu.Unlock()
}

// next moves to the node after from.
func (c *Client) next(from string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	i := 0
	for j, a := range c.addrs {
		if a == from {
			i = (j + 1) % len(c.addrs)
		}
	}
	c.leader = c.addrs[i]
	return c.leader
}

// backoff returns a full-jitter delay for retry n (0-based): uniform in
// [0, min(cap, base * 2^n)].
func (c *Client) backoff(n int) time.Duration {
	ceil := c.opts.BackoffBase << min(n, 20)
	if ceil > c.opts.BackoffCap || ceil <= 0 {
		ceil = c.opts.BackoffCap
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Duration(c.rng.Int64N(int64(ceil) + 1))
}

// errDeadline is internal: do ran out of time.
var errDeadline = errors.New("deadline")

// do sends body to path until it gets a definite answer or the deadline
// passes. A definite answer is 200 or a 4xx other than 421 and 429.
func (c *Client) do(ctx context.Context, path string, body any) (int, api.Response, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return 0, api.Response{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.opts.Deadline)
	defer cancel()
	addr := c.target()
	if c.opts.Spread {
		c.mu.Lock()
		addr = c.addrs[c.rng.IntN(len(c.addrs))]
		c.mu.Unlock()
	}
	for retry := 0; ; retry++ {
		code, resp, err := c.attempt(ctx, addr+path, payload)
		switch {
		case err == nil && code == http.StatusOK:
			c.setTarget(addr)
			return code, resp, nil
		case err == nil && code == http.StatusMisdirectedRequest:
			if h := resp.LeaderAddr; h != "" && normalize(h) != addr {
				addr = normalize(h)
				c.setTarget(addr)
				continue // follow the hint at once
			}
			addr = c.next(addr) // no leader known yet: try the next node, after a pause
		case err == nil && (code == http.StatusTooManyRequests || code == http.StatusServiceUnavailable):
			// Overloaded, or the outcome is unknown at that node (it timed
			// out or lost leadership). Same (session, seq), same node, later;
			// a node that lost leadership will answer NotLeader next time.
		case err == nil:
			return code, resp, nil // definite: 400, 409, 410
		default:
			if ctx.Err() != nil {
				return 0, api.Response{}, errDeadline
			}
			addr = c.next(addr) // connection error or attempt timeout
		}
		select {
		case <-ctx.Done():
			return 0, api.Response{}, errDeadline
		case <-time.After(c.backoff(retry)):
		}
	}
}

func (c *Client) attempt(ctx context.Context, url string, payload []byte) (int, api.Response, error) {
	actx, cancel := context.WithTimeout(ctx, c.opts.AttemptTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(actx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return 0, api.Response{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return 0, api.Response{}, err
	}
	defer res.Body.Close()
	var resp api.Response
	b, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	if err != nil {
		return 0, api.Response{}, err
	}
	if len(b) > 0 {
		if err := json.Unmarshal(b, &resp); err != nil {
			return 0, api.Response{}, fmt.Errorf("client: bad response from %s: %w", url, err)
		}
	}
	return res.StatusCode, resp, nil
}

// Get reads key linearizably (the leader confirms it still leads first).
func (c *Client) Get(ctx context.Context, key string) (Item, bool, error) {
	code, resp, err := c.do(ctx, "/v1/GetItem", api.GetRequest{Key: key})
	if errors.Is(err, errDeadline) {
		return nil, false, ErrDeadline
	}
	if err != nil {
		return nil, false, err
	}
	if code != http.StatusOK {
		return nil, false, &APIError{Status: code, Code: resp.Error, Message: resp.Message}
	}
	return resp.Item, resp.Found, nil
}

// NewSession registers a session through the log. If a registration's
// reply is lost the retry registers another one; the orphan is evicted
// eventually and costs nothing else.
func (c *Client) NewSession(ctx context.Context) (*Session, error) {
	code, resp, err := c.do(ctx, "/v1/RegisterSession", struct{}{})
	if errors.Is(err, errDeadline) {
		return nil, ErrDeadline
	}
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK || resp.Session == 0 {
		return nil, &APIError{Status: code, Code: resp.Error, Message: resp.Message}
	}
	return &Session{c: c, id: resp.Session}, nil
}

// Status asks one node for its status (cheap: no state hash).
func (c *Client) Status(ctx context.Context, addr string) (Status, error) {
	return c.status(ctx, addr, "/status")
}

// StatusWithHash also asks for the state hash. The node scans its whole
// state for it, so do not poll this under load.
func (c *Client) StatusWithHash(ctx context.Context, addr string) (Status, error) {
	return c.status(ctx, addr, "/status?hash=1")
}

func (c *Client) status(ctx context.Context, addr, path string) (Status, error) {
	ctx, cancel := context.WithTimeout(ctx, c.opts.AttemptTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, normalize(addr)+path, nil)
	if err != nil {
		return Status{}, err
	}
	res, err := c.http.Do(req)
	if err != nil {
		return Status{}, err
	}
	defer res.Body.Close()
	var st Status
	if res.StatusCode != http.StatusOK {
		return st, fmt.Errorf("client: status %d from %s", res.StatusCode, addr)
	}
	return st, json.NewDecoder(res.Body).Decode(&st)
}

// Session is one client session: writes in order, one at a time.
type Session struct {
	c      *Client
	mu     sync.Mutex
	id     uint64
	seq    uint64
	broken bool
}

// ID returns the session id (the log index of its registration).
func (s *Session) ID() uint64 { return s.id }

// Seq returns the sequence number of the last write sent.
func (s *Session) Seq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seq
}

func (s *Session) write(ctx context.Context, path string, req api.WriteRequest) (api.Response, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.broken {
		return api.Response{}, ErrSessionBroken
	}
	s.seq++
	req.Session, req.Seq = s.id, s.seq
	code, resp, err := s.c.do(ctx, path, req)
	switch {
	case errors.Is(err, errDeadline):
		s.broken = true
		return resp, ErrUnknownOutcome
	case err != nil:
		s.broken = true // we cannot tell what happened to this seq
		return resp, fmt.Errorf("%w: %v", ErrUnknownOutcome, err)
	case code == http.StatusOK:
		return resp, nil
	case code == http.StatusConflict:
		return resp, ErrConditionFailed
	case code == http.StatusGone:
		// The session is gone, so this seq was not applied now. But an
		// earlier attempt of it may have been, before the session was
		// evicted: only the server knew, and it forgot.
		s.broken = true
		return resp, ErrUnknownOutcome
	}
	return resp, &APIError{Status: code, Code: resp.Error, Message: resp.Message}
}

// Put replaces the item at key if cond holds (nil: always).
func (s *Session) Put(ctx context.Context, key string, item Item, cond *Cond) error {
	_, err := s.write(ctx, "/v1/PutItem", api.WriteRequest{Key: key, Item: item, Condition: cond})
	return err
}

// Update applies u to the item at key if cond holds, and returns the item
// as written.
func (s *Session) Update(ctx context.Context, key string, u Update, cond *Cond) (Item, error) {
	resp, err := s.write(ctx, "/v1/UpdateItem", api.WriteRequest{Key: key, Update: &u, Condition: cond, ReturnValues: "ALL_NEW"})
	return resp.Item, err
}

// Delete removes the item at key if cond holds.
func (s *Session) Delete(ctx context.Context, key string, cond *Cond) error {
	_, err := s.write(ctx, "/v1/DeleteItem", api.WriteRequest{Key: key, Condition: cond})
	return err
}
