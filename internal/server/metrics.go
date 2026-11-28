package server

import (
	"fmt"
	"io"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/jsm05/quorum/internal/api"
)

// metrics are written by hand in the Prometheus text format (no client
// library: DESIGN, standard library only).
type metrics struct {
	mu           sync.Mutex
	requests     map[[2]string]int64 // (op, code) -> count
	writeLatency *histogram
	// The time breakdown of a write (EVAL 5.7).
	queueWait  *histogram // accepted by HTTP -> picked up by the loop
	commitWait *histogram // picked up -> applied (WAL fsync, replication, apply)
	fsync      *histogram // every fsync of the node's files
	loopTurn   *histogram // one loop turn, including any inline flush or compaction
	throttled  atomic.Int64
	dropped    atomic.Int64 // stale requests not proposed (M16)
	slowTurns  atomic.Int64 // loop turns over 100 ms
	loopDrops  atomic.Int64
}

func newMetrics() *metrics {
	b := func() *histogram {
		return newHistogram([]float64{.0001, .0002, .0005, .001, .002, .005, .01, .02, .05, .1, .2, .5, 1, 2, 5})
	}
	return &metrics{requests: map[[2]string]int64{}, writeLatency: b(), queueWait: b(), commitWait: b(), fsync: b(), loopTurn: b()}
}

func (m *metrics) request(op string, code int) {
	m.mu.Lock()
	m.requests[[2]string{op, fmt.Sprint(code)}]++
	m.mu.Unlock()
}

type histogram struct {
	mu      sync.Mutex
	bounds  []float64
	counts  []int64 // one per bound, plus +Inf
	sum     float64
	samples int64
	max     float64
}

func newHistogram(bounds []float64) *histogram {
	return &histogram{bounds: bounds, counts: make([]int64, len(bounds)+1)}
}

func (h *histogram) observe(v float64) {
	h.mu.Lock()
	h.counts[sort.SearchFloat64s(h.bounds, v)]++
	h.sum += v
	h.samples++
	h.max = max(h.max, v)
	h.mu.Unlock()
}

func (m *metrics) write(w io.Writer, st api.Status, ts TransportStats) {
	isLeader := 0
	if st.Role == "Leader" {
		isLeader = 1
	}
	fmt.Fprintf(w, "# HELP quorum_raft_term Current Raft term.\n# TYPE quorum_raft_term gauge\nquorum_raft_term %d\n", st.Term)
	fmt.Fprintf(w, "# TYPE quorum_raft_commit_index gauge\nquorum_raft_commit_index %d\n", st.Commit)
	fmt.Fprintf(w, "# TYPE quorum_raft_applied_index gauge\nquorum_raft_applied_index %d\n", st.Applied)
	fmt.Fprintf(w, "# TYPE quorum_raft_leader gauge\nquorum_raft_leader %d\n", st.Leader)
	fmt.Fprintf(w, "# TYPE quorum_is_leader gauge\nquorum_is_leader %d\n", isLeader)
	fmt.Fprintf(w, "# TYPE quorum_proposals_throttled_total counter\nquorum_proposals_throttled_total %d\n", m.throttled.Load())
	fmt.Fprintf(w, "# TYPE quorum_requests_dropped_stale_total counter\nquorum_requests_dropped_stale_total %d\n", m.dropped.Load())
	fmt.Fprintf(w, "# TYPE quorum_slow_loop_turns_total counter\nquorum_slow_loop_turns_total %d\n", m.slowTurns.Load())
	fmt.Fprintf(w, "# TYPE quorum_loop_dropped_messages_total counter\nquorum_loop_dropped_messages_total %d\n", m.loopDrops.Load())
	fmt.Fprintf(w, "# TYPE quorum_transport_sent_total counter\nquorum_transport_sent_total %d\n", ts.Sent)
	fmt.Fprintf(w, "# TYPE quorum_transport_sent_bytes_total counter\nquorum_transport_sent_bytes_total %d\n", ts.SentBytes)
	fmt.Fprintf(w, "# TYPE quorum_transport_received_total counter\nquorum_transport_received_total %d\n", ts.Received)
	fmt.Fprintf(w, "# TYPE quorum_transport_dropped_total counter\nquorum_transport_dropped_total %d\n", ts.Dropped)
	fmt.Fprintf(w, "# TYPE quorum_transport_bad_frames_total counter\nquorum_transport_bad_frames_total %d\n", ts.BadFrames)

	m.mu.Lock()
	keys := make([][2]string, 0, len(m.requests))
	for k := range m.requests {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b [2]string) int {
		if c := compareStr(a[0], b[0]); c != 0 {
			return c
		}
		return compareStr(a[1], b[1])
	})
	fmt.Fprintf(w, "# TYPE quorum_requests_total counter\n")
	for _, k := range keys {
		fmt.Fprintf(w, "quorum_requests_total{op=%q,code=%q} %d\n", k[0], k[1], m.requests[k])
	}
	m.mu.Unlock()

	writeHist(w, "quorum_write_seconds", "Latency of successful writes, accepted to answered.", m.writeLatency)
	writeHist(w, "quorum_queue_wait_seconds", "Time a request waited for the event loop.", m.queueWait)
	writeHist(w, "quorum_commit_wait_seconds", "Time from the loop taking a write to its result (fsync, replication, apply).", m.commitWait)
	writeHist(w, "quorum_fsync_seconds", "Duration of every fsync of the node's files.", m.fsync)
	writeHist(w, "quorum_loop_turn_seconds", "Duration of one event-loop turn, including inline flushes and compactions.", m.loopTurn)
}

func writeHist(w io.Writer, name, help string, h *histogram) {
	h.mu.Lock()
	defer h.mu.Unlock()
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s histogram\n", name, help, name)
	var cum int64
	for i, b := range h.bounds {
		cum += h.counts[i]
		fmt.Fprintf(w, "%s_bucket{le=\"%g\"} %d\n", name, b, cum)
	}
	cum += h.counts[len(h.bounds)]
	fmt.Fprintf(w, "%s_bucket{le=\"+Inf\"} %d\n%s_sum %g\n%s_count %d\n", name, cum, name, h.sum, name, h.samples)
	fmt.Fprintf(w, "# TYPE %s_max gauge\n%s_max %g\n", name, name, h.max)
}

func compareStr(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}
