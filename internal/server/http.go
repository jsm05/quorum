package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/jsm05/quorum/internal/api"
	"github.com/jsm05/quorum/internal/bugs"
	"github.com/jsm05/quorum/internal/kv"
	"github.com/jsm05/quorum/internal/lsm"
	"github.com/jsm05/quorum/internal/raft"
)

// request is a client request waiting for the loop.
type request struct {
	read bool
	key  string
	data []byte
	cmd  kv.Command      // the decoded write (planted bugs B03 and B10 look at it)
	done chan reply      // buffered: the loop never blocks on it
	ctx  context.Context // the HTTP request's: done once the client has gone

	queued, picked time.Time // for the time breakdown (EVAL 5.7)
}

type reply struct {
	res        kv.Result
	err        error
	notLeader  bool
	leader     raft.ID
	overloaded bool // not proposed: it waited too long in the queue
}

// handle starts a request on the loop goroutine. Its reply arrives later,
// from the node's callback, also on the loop goroutine.
func (s *Server) handle(r *request) {
	r.picked = time.Now()
	s.m.queueWait.observe(r.picked.Sub(r.queued).Seconds())
	// Stale requests are not proposed (M16). If the client has gone, its
	// attempt timed out and it will retry; if the request waited longer
	// than MaxQueueWait, the client is about to. Proposing either would add
	// a log entry, replicated and fsynced, that nobody waits for, and under
	// overload those entries are what kept the queue full.
	if r.ctx != nil && r.ctx.Err() != nil {
		s.m.dropped.Add(1)
		return
	}
	if s.cfg.MaxQueueWait > 0 && r.picked.Sub(r.queued) > s.cfg.MaxQueueWait {
		s.m.dropped.Add(1)
		r.done <- reply{overloaded: true}
		return
	}
	cb := func(res kv.Result, err error) {
		if !r.read {
			s.m.commitWait.observe(time.Since(r.picked).Seconds())
		}
		r.done <- reply{res: res, err: err}
	}
	if s.plantedBug(r) {
		return
	}
	var err error
	if r.read {
		err = s.node.Read(r.key, cb)
	} else {
		err = s.node.Propose(r.data, cb)
	}
	if errors.Is(err, raft.ErrNotLeader) {
		r.done <- reply{notLeader: true, leader: s.node.Status().Lead}
	} else if err != nil {
		r.done <- reply{err: err}
	}
}

// plantedBug runs the request-handling planted bugs, the same ones the
// simulator's request handler has (internal/raftsim), so M12 can check
// that real-process runs catch them. In a normal build bugs.On is a
// constant false and this compiles to nothing. It reports whether it
// answered the request.
func (s *Server) plantedBug(r *request) bool {
	st := s.node.Status()
	leader := st.Role == raft.Leader
	isWrite := !r.read && (r.cmd.Kind == kv.CmdPut || r.cmd.Kind == kv.CmdUpdate || r.cmd.Kind == kv.CmdDelete)
	switch {
	case r.read && (bugs.On(bugs.B02) || (bugs.On(bugs.B01) && leader)):
		// B01, B02: answer reads from local state without ReadIndex.
		it, ok := s.node.SM().Get(r.key)
		r.done <- reply{res: kv.Result{Status: kv.StatusOK, Found: ok, Item: it}}
		return true
	case bugs.On(bugs.B10) && isWrite && leader && r.cmd.Cond != nil:
		// B10: check the condition on the leader now, not at apply time.
		if !s.node.SM().CondHolds(r.cmd.Key, r.cmd.Cond) {
			r.done <- reply{res: kv.Result{Status: kv.StatusConditionFailed}}
			return true
		}
		r.cmd.Cond = nil
		r.data = kv.Encode(r.cmd)
	case bugs.On(bugs.B03) && isWrite && leader:
		// B03: acknowledge a write before it commits.
		if s.node.Propose(r.data, nil) == nil {
			r.done <- reply{res: s.node.SM().Preview(r.data)}
		} else {
			r.done <- reply{notLeader: true, leader: st.Lead}
		}
		return true
	}
	return false
}

const maxBody = 1 << 20

// Handler returns the HTTP API.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/RegisterSession", func(w http.ResponseWriter, r *http.Request) {
		s.serveWrite(w, r, "RegisterSession", func(*api.WriteRequest) (kv.Command, error) {
			return kv.Command{Kind: kv.CmdRegister}, nil
		})
	})
	for path, kind := range map[string]kv.CmdKind{"PutItem": kv.CmdPut, "UpdateItem": kv.CmdUpdate, "DeleteItem": kv.CmdDelete} {
		mux.HandleFunc("POST /v1/"+path, func(w http.ResponseWriter, r *http.Request) {
			s.serveWrite(w, r, path, func(req *api.WriteRequest) (kv.Command, error) { return req.Command(kind) })
		})
	}
	mux.HandleFunc("POST /v1/GetItem", s.serveGet)
	mux.HandleFunc("GET /status", s.serveStatus)
	mux.HandleFunc("GET /metrics", s.serveMetrics)
	mux.HandleFunc("GET /debug/engine", s.serveEngine)
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func (s *Server) fail(w http.ResponseWriter, op string, code int, errCode, msg string) {
	s.m.request(op, code)
	writeJSON(w, code, api.Response{Error: errCode, Message: msg})
}

func (s *Server) serveWrite(w http.ResponseWriter, r *http.Request, op string, build func(*api.WriteRequest) (kv.Command, error)) {
	start := time.Now()
	var req api.WriteRequest
	if err := decodeBody(r, &req); err != nil {
		s.fail(w, op, http.StatusBadRequest, api.ErrValidation, err.Error())
		return
	}
	cmd, err := build(&req)
	if err != nil {
		s.fail(w, op, http.StatusBadRequest, api.ErrValidation, err.Error())
		return
	}
	s.submit(w, r, op, start, &request{data: kv.Encode(cmd), cmd: cmd, done: make(chan reply, 1), ctx: r.Context()})
}

func (s *Server) serveGet(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	var req api.GetRequest
	if err := decodeBody(r, &req); err != nil || req.Key == "" {
		msg := "Key is required"
		if err != nil {
			msg = err.Error()
		}
		s.fail(w, "GetItem", http.StatusBadRequest, api.ErrValidation, msg)
		return
	}
	s.submit(w, r, "GetItem", start, &request{read: true, key: req.Key, done: make(chan reply, 1), ctx: r.Context()})
}

func decodeBody(r *http.Request, v any) error {
	dec := json.NewDecoder(io.LimitReader(r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("bad request body: %w", err)
	}
	return nil
}

// submit queues a request for the loop and writes its reply. A full queue
// answers 429 at once: queueing without bound would only turn overload
// into timeouts and memory growth (DESIGN 8.5 backpressure).
func (s *Server) submit(w http.ResponseWriter, r *http.Request, op string, start time.Time, req *request) {
	req.queued = time.Now()
	select {
	case s.reqs <- req:
	default:
		s.m.throttled.Add(1)
		s.fail(w, op, http.StatusTooManyRequests, api.ErrThrottled, "proposal queue full")
		return
	}
	timer := time.NewTimer(s.cfg.RequestTimeout)
	defer timer.Stop()
	var rep reply
	select {
	case rep = <-req.done:
	case <-timer.C:
		s.fail(w, op, http.StatusServiceUnavailable, api.ErrUnavailable, "timed out; the outcome is unknown, retry with the same session and seq")
		return
	case <-r.Context().Done():
		s.m.request(op, 499)
		return
	case <-s.ctx.Done():
		s.fail(w, op, http.StatusServiceUnavailable, api.ErrUnavailable, "server shutting down")
		return
	}
	switch {
	case rep.overloaded:
		s.fail(w, op, http.StatusServiceUnavailable, api.ErrThrottled, "overloaded: not proposed, safe to retry")
		return
	case rep.notLeader:
		s.m.request(op, http.StatusMisdirectedRequest)
		resp := api.Response{Error: api.ErrNotLeader, Message: "not the leader"}
		if rep.leader != raft.None {
			resp.LeaderAddr = s.cfg.APIs[rep.leader]
		}
		writeJSON(w, http.StatusMisdirectedRequest, resp)
		return
	case rep.err != nil:
		s.fail(w, op, http.StatusServiceUnavailable, api.ErrUnavailable, rep.err.Error())
		return
	}
	code, resp := resultResponse(rep.res)
	s.m.request(op, code)
	if code == http.StatusOK && !req.read {
		s.m.writeLatency.observe(time.Since(start).Seconds())
	}
	writeJSON(w, code, resp)
}

func resultResponse(r kv.Result) (int, api.Response) {
	switch r.Status {
	case kv.StatusOK:
		return http.StatusOK, api.Response{Item: api.ItemFromKV(r.Item), Found: r.Found, Session: r.Session}
	case kv.StatusConditionFailed:
		return http.StatusConflict, api.Response{Error: api.ErrCondition, Message: "the condition did not hold"}
	case kv.StatusSessionExpired:
		return http.StatusGone, api.Response{Error: api.ErrSessionExpiry, Message: "unknown or evicted session; open a new one"}
	case kv.StatusStale:
		return http.StatusBadRequest, api.Response{Error: api.ErrStale, Message: "seq is lower than the session's last"}
	}
	return http.StatusBadRequest, api.Response{Error: api.ErrValidation, Message: r.Err}
}

// status reads the node's status on the loop. withHash adds the state
// hash, which scans the whole state machine and so stalls the loop for as
// long as that takes: only on request (/status?hash=1), never on the
// paths that poll (M13 found /status polling under load stalling the loop
// long enough to cause elections).
func (s *Server) status(withHash bool) (api.Status, error) {
	var st api.Status
	err := s.call(func() {
		rs := s.node.Status()
		st = api.Status{ID: int(rs.ID), Role: rs.Role.String(), Term: rs.Term, Leader: int(rs.Lead),
			Commit: rs.Commit, Applied: rs.Applied, LastIndex: rs.LastIndex, SnapIndex: rs.SnapIndex}
		if withHash {
			st.StateHash = fmt.Sprintf("%016x", s.node.StateHash())
		}
		if rs.Lead != raft.None {
			st.LeaderAddr = s.cfg.APIs[rs.Lead]
		}
	})
	return st, err
}

func (s *Server) serveStatus(w http.ResponseWriter, r *http.Request) {
	st, err := s.status(r.URL.Query().Get("hash") == "1")
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, api.Response{Error: api.ErrUnavailable, Message: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) serveMetrics(w http.ResponseWriter, r *http.Request) {
	st, err := s.status(false)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	s.m.write(w, st, s.tr.Stats())
}

// EngineReport is the body of GET /debug/engine: the LSM engine's counters
// and its space amplification (EVAL 7). The scan makes it expensive.
type EngineReport struct {
	Metrics  lsm.Metrics `json:"metrics"`
	SpaceAmp float64     `json:"space_amp"`
	WriteAmp float64     `json:"write_amp"`
}

func (s *Server) serveEngine(w http.ResponseWriter, r *http.Request) {
	type engine interface {
		EngineMetrics() lsm.Metrics
		SpaceAmp() (float64, error)
	}
	var rep EngineReport
	var err error
	ok := false
	if cerr := s.call(func() {
		e, isLSM := s.node.SM().(engine)
		if !isLSM {
			return
		}
		ok = true
		rep.Metrics = e.EngineMetrics()
		rep.WriteAmp = rep.Metrics.WriteAmp()
		rep.SpaceAmp, err = e.SpaceAmp()
	}); cerr != nil {
		err = cerr
	}
	switch {
	case err != nil:
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	case !ok:
		http.Error(w, "not an LSM engine", http.StatusNotFound)
	default:
		writeJSON(w, http.StatusOK, rep)
	}
}
