package relay

import (
	"fmt"
	"io"
	"sort"
	"strconv"
	"sync/atomic"
	"time"
)

// latencyBuckets are the upper bounds in seconds. A value goes into the
// first bucket whose bound is greater than or equal to it.
var latencyBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// histogram counts durations. Every field is atomic, so observe and
// snapshot need no lock.
type histogram struct {
	counts []atomic.Int64 // one per bound, plus one for +Inf
	sumNs  atomic.Int64
}

func newHistogram() *histogram {
	return &histogram{counts: make([]atomic.Int64, len(latencyBuckets)+1)}
}

func (h *histogram) observe(d time.Duration) {
	h.counts[sort.SearchFloat64s(latencyBuckets, d.Seconds())].Add(1)
	h.sumNs.Add(int64(d))
}

// snapshot returns cumulative counts (one per bound plus +Inf) and the sum in seconds.
// The total is the last cumulative count, so +Inf and _count always agree.
func (h *histogram) snapshot() (cum []int64, sum float64) {
	cum = make([]int64, len(h.counts))
	var run int64
	for i := range h.counts {
		run += h.counts[i].Load()
		cum[i] = run
	}
	return cum, time.Duration(h.sumNs.Load()).Seconds()
}

// writeSeries writes the bucket, sum and count lines for one target.
func (h *histogram) writeSeries(w io.Writer, name, target string) {
	cum, sum := h.snapshot()
	for i, b := range latencyBuckets {
		fmt.Fprintf(w, "%s_bucket{target=%q,le=%q} %d\n", name, target, strconv.FormatFloat(b, 'g', -1, 64), cum[i])
	}
	total := cum[len(cum)-1]
	fmt.Fprintf(w, "%s_bucket{target=%q,le=\"+Inf\"} %d\n", name, target, total)
	fmt.Fprintf(w, "%s_sum{target=%q} %.6f\n", name, target, sum)
	fmt.Fprintf(w, "%s_count{target=%q} %d\n", name, target, total)
}
