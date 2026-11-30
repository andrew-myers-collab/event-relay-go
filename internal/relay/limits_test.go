package relay

import (
	"bytes"
	"math"
	"strings"
	"testing"
	"time"
)

func TestBreakerStateMachine(t *testing.T) {
	t0 := time.Unix(1000, 0)
	b := newBreaker(3, time.Second)

	// Two failures, a success, two failures: the success resets the count.
	b.failure(t0)
	b.failure(t0)
	b.success()
	if b.failure(t0) || b.failure(t0) {
		t.Fatal("opened before three failures in a row")
	}
	if !b.failure(t0) || b.state != breakerOpen || b.opens != 1 {
		t.Fatalf("third failure in a row did not open: %+v", b)
	}

	// Open: refuse until the cooldown ends.
	if b.allow(t0.Add(999 * time.Millisecond)) {
		t.Fatal("allowed a call during the cooldown")
	}
	b.success() // a late result from before the trip changes nothing
	if b.state != breakerOpen {
		t.Fatal("late success closed an open breaker")
	}

	// Half-open: exactly one probe.
	t1 := t0.Add(time.Second)
	if !b.allow(t1) || b.state != breakerHalfOpen {
		t.Fatal("no probe after the cooldown")
	}
	if b.allow(t1) {
		t.Fatal("second probe while the first is open")
	}

	// A failed probe opens the breaker again, with a new cooldown.
	if !b.failure(t1) || b.opens != 2 {
		t.Fatalf("failed probe did not reopen: %+v", b)
	}
	if b.allow(t1.Add(time.Second - 1)) {
		t.Fatal("allowed a call during the second cooldown")
	}

	// A probe that never finishes can be given back.
	t2 := t1.Add(time.Second)
	if !b.allow(t2) {
		t.Fatal("no probe after the second cooldown")
	}
	b.cancel()
	if !b.allow(t2) {
		t.Fatal("cancelled probe was not given back")
	}

	// A good probe closes the breaker.
	b.success()
	if b.state != breakerClosed || !b.allow(t2) || !b.allow(t2) {
		t.Fatalf("good probe did not close: %+v", b)
	}
	if got := breakerHalfOpen.String() + breakerOpen.String() + breakerClosed.String(); got != "half-openopenclosed" {
		t.Errorf("state names = %q", got)
	}
}

func TestBucketRefillsAndCaps(t *testing.T) {
	t0 := time.Unix(1000, 0)
	b := newBucket(10, 2, t0) // 10 per second, burst of 2

	for i := 0; i < 2; i++ {
		if !b.ready(t0) {
			t.Fatalf("burst token %d missing", i)
		}
		b.take()
	}
	if b.ready(t0) {
		t.Fatal("third token at the same instant")
	}
	if b.ready(t0.Add(50 * time.Millisecond)) {
		t.Fatal("half a token counted as a whole one")
	}
	if !b.ready(t0.Add(150 * time.Millisecond)) { // 0.5 + 1.0 tokens
		t.Fatal("no token after 150ms")
	}
	b.take()
	if b.ready(t0.Add(150 * time.Millisecond)) {
		t.Fatal("token left over after take")
	}

	// A long pause refills to the burst size and no more.
	late := t0.Add(time.Hour)
	for i := 0; i < 2; i++ {
		if !b.ready(late) {
			t.Fatalf("token %d missing after a long pause", i)
		}
		b.take()
	}
	if b.ready(late) {
		t.Fatal("bucket grew past its burst size")
	}
}

func TestHistogramBucketsAndText(t *testing.T) {
	h := newHistogram()
	for _, d := range []time.Duration{3 * time.Millisecond, 7 * time.Millisecond, 300 * time.Millisecond, 20 * time.Second} {
		h.observe(d)
	}
	cum, sum := h.snapshot()
	want := []int64{1, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 4} // 11 bounds plus +Inf
	if len(cum) != len(want) {
		t.Fatalf("got %d buckets, want %d", len(cum), len(want))
	}
	for i := range want {
		if cum[i] != want[i] {
			t.Errorf("bucket %d = %d, want %d", i, cum[i], want[i])
		}
	}
	if math.Abs(sum-20.31) > 1e-9 {
		t.Errorf("sum = %v, want 20.31", sum)
	}

	var buf bytes.Buffer
	h.writeSeries(&buf, "relay_x", "wms")
	out := buf.String()
	for _, line := range []string{
		`relay_x_bucket{target="wms",le="0.005"} 1` + "\n",
		`relay_x_bucket{target="wms",le="1"} 3` + "\n",
		`relay_x_bucket{target="wms",le="+Inf"} 4` + "\n",
		`relay_x_sum{target="wms"} 20.310000` + "\n",
		`relay_x_count{target="wms"} 4` + "\n",
	} {
		if !strings.Contains(out, line) {
			t.Errorf("output lacks %q:\n%s", line, out)
		}
	}
}
