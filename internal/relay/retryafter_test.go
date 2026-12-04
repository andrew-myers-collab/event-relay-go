package relay

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// retryWait delivers one job, without the scheduler, to a target that
// answers code with the given Retry-After header. It returns the range in
// which the wait before the next attempt must be. Jitter is 0, so the
// backoff of the first retry is min(base, maxBackoff) / 2.
func retryWait(t *testing.T, code int, retryAfter string, base, maxBackoff time.Duration) (lo, hi time.Duration) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		w.WriteHeader(code)
	}))
	t.Cleanup(srv.Close)
	r := newRelay(t, t.TempDir(), map[string]string{"wms": srv.URL}, func(c *Config) {
		c.BaseBackoff, c.MaxBackoff = base, maxBackoff
		c.Jitter = func() float64 { return 0 }
	})
	if _, _, err := r.Ingest("DEMO-RA-1", payload("DEMO-RA-1")); err != nil {
		t.Fatal(err)
	}
	due := r.due()
	if len(due) != 1 {
		t.Fatalf("%d due jobs, want 1", len(due))
	}
	j := due[0]
	start := time.Now()
	r.deliver(j)
	end := time.Now()
	if j.Attempts != 1 || r.Snapshot().Pending != 1 {
		t.Fatalf("attempts=%d pending=%d, want a retry", j.Attempts, r.Snapshot().Pending)
	}
	return j.NextAttemptAt.Sub(end), j.NextAttemptAt.Sub(start)
}

func checkWait(t *testing.T, what string, lo, hi, want time.Duration) {
	t.Helper()
	if want < lo || want > hi {
		t.Errorf("%s: wait is between %v and %v, want %v", what, lo, hi, want)
	}
}

func TestRetryAfterLargerThanBackoffWins(t *testing.T) {
	// Backoff is 50ms; Retry-After asks for 5s.
	lo, hi := retryWait(t, http.StatusServiceUnavailable, "5", 100*time.Millisecond, time.Hour)
	checkWait(t, "503 Retry-After: 5", lo, hi, 5*time.Second)
	lo, hi = retryWait(t, http.StatusTooManyRequests, " 7 ", 100*time.Millisecond, time.Hour)
	checkWait(t, "429 Retry-After: 7", lo, hi, 7*time.Second)
}

func TestRetryAfterSmallerThanBackoffLoses(t *testing.T) {
	// Backoff is 5s; Retry-After asks for 1s.
	lo, hi := retryWait(t, http.StatusTooManyRequests, "1", 10*time.Second, time.Hour)
	checkWait(t, "429 Retry-After: 1", lo, hi, 5*time.Second)
	lo, hi = retryWait(t, http.StatusServiceUnavailable, "0", 10*time.Second, time.Hour)
	checkWait(t, "503 Retry-After: 0", lo, hi, 5*time.Second)
}

func TestRetryAfterCappedByMaxBackoff(t *testing.T) {
	lo, hi := retryWait(t, http.StatusServiceUnavailable, "3600", 100*time.Millisecond, 2*time.Second)
	checkWait(t, "Retry-After: 3600", lo, hi, 2*time.Second)
	// A number too large for a Duration is capped, not wrapped.
	lo, hi = retryWait(t, http.StatusServiceUnavailable, "99999999999999999999", 100*time.Millisecond, 2*time.Second)
	checkWait(t, "huge Retry-After", lo, hi, 2*time.Second)
	if got := retryDelay(time.Second, 10*time.Second, 3*time.Second); got != 3*time.Second {
		t.Errorf("retryDelay = %v, want 3s", got)
	}
}

func TestRetryAfterBadValueIgnored(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"":                              0,
		"12":                            12 * time.Second,
		" 3 ":                           3 * time.Second,
		"-5":                            0,
		"+5":                            0,
		"1.5":                           0,
		"soon":                          0,
		"Wed, 21 Oct 2026 07:28:00 GMT": 0,
		"99999999999999999999":          maxRetryAfter,
	} {
		if got := parseRetryAfter(in); got != want {
			t.Errorf("parseRetryAfter(%q) = %v, want %v", in, got, want)
		}
	}
	// A date form and a negative value fall back to the 50ms backoff.
	lo, hi := retryWait(t, http.StatusServiceUnavailable, "Wed, 21 Oct 2026 07:28:00 GMT", 100*time.Millisecond, time.Hour)
	checkWait(t, "date form", lo, hi, 50*time.Millisecond)
	lo, hi = retryWait(t, http.StatusTooManyRequests, "-30", 100*time.Millisecond, time.Hour)
	checkWait(t, "negative", lo, hi, 50*time.Millisecond)
	// Only 429 and 503 are read; a 500 with Retry-After uses the backoff.
	lo, hi = retryWait(t, http.StatusInternalServerError, "5", 100*time.Millisecond, time.Hour)
	checkWait(t, "500 with Retry-After", lo, hi, 50*time.Millisecond)
}
