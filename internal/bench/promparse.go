package bench

import (
	"bufio"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

// PromHist is one histogram scraped from /metrics.
type PromHist struct {
	Bounds []float64 // seconds, +Inf last
	Counts []float64 // cumulative
	Sum    float64
	Count  float64
	Max    float64
}

// ParseHists extracts the histograms (and their _max gauges) from a
// Prometheus text page.
func ParseHists(text string) map[string]*PromHist {
	out := map[string]*PromHist{}
	get := func(name string) *PromHist {
		if out[name] == nil {
			out[name] = &PromHist{}
		}
		return out[name]
	}
	sc := bufio.NewScanner(strings.NewReader(text))
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "#") || line == "" {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		v, err := strconv.ParseFloat(line[i+1:], 64)
		if err != nil {
			continue
		}
		name := line[:i]
		switch {
		case strings.Contains(name, "_bucket{le=\""):
			base := name[:strings.Index(name, "_bucket")]
			le := name[strings.Index(name, "le=\"")+4 : len(name)-2]
			b := math.Inf(1)
			if le != "+Inf" {
				b, _ = strconv.ParseFloat(le, 64)
			}
			h := get(base)
			h.Bounds = append(h.Bounds, b)
			h.Counts = append(h.Counts, v)
		case strings.HasSuffix(name, "_sum"):
			get(strings.TrimSuffix(name, "_sum")).Sum = v
		case strings.HasSuffix(name, "_count"):
			get(strings.TrimSuffix(name, "_count")).Count = v
		case strings.HasSuffix(name, "_max"):
			get(strings.TrimSuffix(name, "_max")).Max = v
		}
	}
	for k, h := range out {
		if len(h.Bounds) == 0 {
			delete(out, k)
		}
	}
	return out
}

// Sub returns h minus an earlier scrape of the same histogram (the max is
// h's: a gauge cannot be subtracted).
func (h *PromHist) Sub(before *PromHist) *PromHist {
	if before == nil {
		return h
	}
	d := &PromHist{Bounds: h.Bounds, Sum: h.Sum - before.Sum, Count: h.Count - before.Count, Max: h.Max}
	for i := range h.Counts {
		d.Counts = append(d.Counts, h.Counts[i]-before.Counts[i])
	}
	return d
}

// Quantile interpolates linearly inside the bucket holding the quantile.
func (h *PromHist) Quantile(q float64) float64 {
	if h.Count == 0 {
		return 0
	}
	rank := q * h.Count
	i := sort.Search(len(h.Counts), func(i int) bool { return h.Counts[i] >= rank })
	if i >= len(h.Bounds) {
		return h.Max
	}
	lo, prev := 0.0, 0.0
	if i > 0 {
		lo, prev = h.Bounds[i-1], h.Counts[i-1]
	}
	hi := h.Bounds[i]
	if math.IsInf(hi, 1) {
		return h.Max
	}
	if h.Counts[i] == prev {
		return hi
	}
	return lo + (hi-lo)*(rank-prev)/(h.Counts[i]-prev)
}

// Breakdown summarises one histogram in milliseconds.
type Breakdown struct {
	Count float64 `json:"count"`
	Mean  float64 `json:"mean_ms"`
	P50   float64 `json:"p50_ms"`
	P99   float64 `json:"p99_ms"`
	Max   float64 `json:"max_ms"`
}

func (h *PromHist) Breakdown() Breakdown {
	if h == nil || h.Count == 0 {
		return Breakdown{}
	}
	r := func(x float64) float64 { v, _ := strconv.ParseFloat(fmt.Sprintf("%.3f", x*1000), 64); return v }
	return Breakdown{Count: h.Count, Mean: r(h.Sum / h.Count), P50: r(h.Quantile(.5)), P99: r(h.Quantile(.99)), Max: r(h.Max)}
}
