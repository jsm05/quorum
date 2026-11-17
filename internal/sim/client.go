package sim

import (
	"time"

	"github.com/jsm05/quorum/internal/check"
)

// ClientBase is the NodeID of the first client. Client i is ClientBase+i.
const ClientBase NodeID = 1000

// ClientRequest and ClientReply are the toy client protocol used in M2.
// M5 replaces it with the session protocol from DESIGN 8.6.
type ClientRequest struct {
	ReqID uint64
	In    check.Input
}

type ClientReply struct {
	ReqID uint64
	Out   check.Output
}

// ClientConfig sets the client's timing.
type ClientConfig struct {
	AttemptTimeout time.Duration // wait this long for a reply before retrying elsewhere
	Deadline       time.Duration // give up (unknown outcome) after this long in total
	MaxThink       time.Duration // random pause between operations, up to this
}

// DefaultClientConfig matches EVAL section 2.2.
var DefaultClientConfig = ClientConfig{
	AttemptTimeout: time.Second,
	Deadline:       5 * time.Second,
	MaxThink:       400 * time.Millisecond,
}

// Client is a simulated client. It runs one operation at a time: think,
// send, wait for the reply, retry on timeout against the next server, give
// up after the deadline. Every operation goes into the shared Recorder.
//
// Retries reuse the same ReqID, so a server that deduplicates by ReqID can
// make them safe. The toy single-node store does; the broken primary-backup
// store does not.
type Client struct {
	id      NodeID
	index   int // zero-indexed, used as the client number in the history
	w       *World
	net     *Network
	rec     *check.Recorder
	wl      *check.Workload
	rng     *rand64
	cfg     ClientConfig
	servers []NodeID
	target  int
	stopAt  time.Duration

	nextReq uint64
	busy    bool
	op      check.OpID
	in      check.Input
	reqID   uint64
	started time.Duration
	attempt int

	completed, abandoned int
}

// AddClients creates n clients that stop starting new operations at stopAt.
func (h *Host) AddClients(n int, cfg ClientConfig, rec *check.Recorder, wl *check.Workload, stopAt time.Duration) []*Client {
	rng := &rand64{h.w.Rand(StreamClients)}
	for i := 0; i < n; i++ {
		c := &Client{
			id:      ClientBase + NodeID(i),
			index:   i,
			w:       h.w,
			net:     h.net,
			rec:     rec,
			wl:      wl,
			rng:     rng,
			cfg:     cfg,
			servers: h.Servers(),
			stopAt:  stopAt,
		}
		h.clients = append(h.clients, c)
	}
	return h.clients
}

// StartClients schedules every client's first operation.
func (h *Host) StartClients() {
	for _, c := range h.clients {
		c.think()
	}
}

func (c *Client) think() {
	if c.w.Now() >= c.stopAt {
		return
	}
	delay := c.rng.between(0, c.cfg.MaxThink)
	c.w.After(delay, "client-op", int(c.id), 0, c.invoke)
}

func (c *Client) invoke() {
	if c.w.Now() >= c.stopAt {
		return
	}
	c.in = c.wl.Next(c.index)
	c.op = c.rec.Invoke(c.index, c.in)
	c.nextReq++
	c.reqID = uint64(c.index)<<32 | c.nextReq // unique across clients
	c.busy = true
	c.started = c.w.Now()
	c.send()
}

func (c *Client) send() {
	c.attempt++
	attempt := c.attempt
	c.net.Send(c.id, c.servers[c.target], ClientRequest{ReqID: c.reqID, In: c.in})
	c.w.After(c.cfg.AttemptTimeout, "client-timeout", int(c.id), attempt, func() { c.timeout(attempt) })
}

func (c *Client) timeout(attempt int) {
	if !c.busy || attempt != c.attempt {
		return // already answered, or a later attempt is in flight
	}
	if c.w.Now()-c.started >= c.cfg.Deadline {
		must(c.rec.Abandon(c.op))
		c.busy = false
		c.abandoned++
		c.think()
		return
	}
	c.target = (c.target + 1) % len(c.servers) // try the next server
	c.send()
}

func (c *Client) receive(from NodeID, payload any) {
	reply, ok := payload.(ClientReply)
	if !ok || !c.busy || reply.ReqID != c.reqID {
		return // a late or duplicated reply for an earlier operation
	}
	must(c.rec.Complete(c.op, reply.Out))
	c.wl.Observe(c.index, c.in, reply.Out)
	c.busy = false
	c.completed++
	c.think()
}

// must panics on a Recorder error. Those mean the harness is broken, and a
// broken harness must never produce a result.
func must(err error) {
	if err != nil {
		panic(err)
	}
}
