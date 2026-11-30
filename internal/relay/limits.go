package relay

import (
	"math"
	"time"
)

type breakerState int

const (
	breakerClosed breakerState = iota
	breakerOpen
	breakerHalfOpen
)

func (s breakerState) String() string {
	switch s {
	case breakerOpen:
		return "open"
	case breakerHalfOpen:
		return "half-open"
	}
	return "closed"
}

// breaker is a circuit breaker for one target.
//
// Closed: calls go out. After threshold failures in a row it opens.
// Open: no calls go out until the cooldown ends.
// Half-open: one probe call goes out. Success closes the breaker and
// failure opens it again.
//
// A breaker is not safe for concurrent use. Relay.mu guards it.
type breaker struct {
	threshold int
	cooldown  time.Duration
	state     breakerState
	fails     int // failures in a row while closed
	openedAt  time.Time
	probing   bool  // a half-open probe is in flight
	opens     int64 // how often the breaker opened
}

func newBreaker(threshold int, cooldown time.Duration) *breaker {
	return &breaker{threshold: threshold, cooldown: cooldown}
}

// allow reports whether a call may go out now. In the half-open state it
// grants one probe and refuses the rest until the probe has a result.
func (b *breaker) allow(now time.Time) bool {
	switch b.state {
	case breakerOpen:
		if now.Sub(b.openedAt) < b.cooldown {
			return false
		}
		b.state, b.probing = breakerHalfOpen, true
		return true
	case breakerHalfOpen:
		if b.probing {
			return false
		}
		b.probing = true
		return true
	}
	return true
}

// success records a call that reached a healthy target.
func (b *breaker) success() {
	if b.state == breakerOpen {
		return // a late result from before the breaker opened
	}
	b.state, b.fails, b.probing = breakerClosed, 0, false
}

// failure records a failed call. It reports whether the breaker just opened.
func (b *breaker) failure(now time.Time) bool {
	switch b.state {
	case breakerHalfOpen:
		b.trip(now)
		return true
	case breakerClosed:
		b.fails++
		if b.fails >= b.threshold {
			b.trip(now)
			return true
		}
	}
	return false
}

func (b *breaker) trip(now time.Time) {
	b.state, b.openedAt, b.fails, b.probing = breakerOpen, now, 0, false
	b.opens++
}

// cancel gives back a probe whose call did not finish (for example at shutdown).
func (b *breaker) cancel() {
	if b.state == breakerHalfOpen {
		b.probing = false
	}
}

// bucket is a token bucket. It refills at rate tokens per second up to burst.
// Relay.mu guards it.
type bucket struct {
	rate, burst, tokens float64
	last                time.Time
}

func newBucket(rate float64, burst int, now time.Time) *bucket {
	return &bucket{rate: rate, burst: float64(burst), tokens: float64(burst), last: now}
}

// ready refills the bucket and reports whether one token is available.
func (b *bucket) ready(now time.Time) bool {
	if d := now.Sub(b.last); d > 0 {
		b.tokens = math.Min(b.burst, b.tokens+d.Seconds()*b.rate)
		b.last = now
	}
	return b.tokens >= 1
}

// take spends one token. Call it only after ready returned true.
func (b *bucket) take() { b.tokens-- }
