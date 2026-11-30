// Package flaky is a fake HTTP receiver for demos and tests. It fails a
// share of requests with 503, rejects one SKU with 422, and counts
// duplicate deliveries by idempotency key. It can also go fully down and
// check request signatures on chosen paths.
package flaky

import (
	"bytes"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"eventrelay/internal/sign"
)

// signatureWindow is how old a signed request may be.
const signatureWindow = 5 * time.Minute

// Receiver is an http.Handler. Use New to make one.
type Receiver struct {
	mu        sync.Mutex
	failRate  float64
	rejectSKU string
	down      bool
	secrets   map[string]string // path -> secret for signed paths
	rnd       *rand.Rand
	accepted  map[string]int // "path key" -> count of 200 responses
	stats     Stats
}

// Stats counts what the receiver saw.
type Stats struct {
	Attempts      int // all requests
	Failures      int // simulated 503s
	Rejects       int // 422s for the reject SKU
	Unique        int // distinct (path, key) pairs accepted
	Duplicates    int // accepted again with a key already seen
	Verified      int // signed requests with a valid signature
	BadSignatures int // signed requests answered with 401
}

// New returns a receiver that fails failRate (0..1) of requests.
// The seed makes the failure pattern repeatable.
func New(failRate float64, seed uint64) *Receiver {
	return &Receiver{
		failRate: failRate,
		rnd:      rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		accepted: map[string]int{},
	}
}

// SetRejectSKU makes the receiver answer 422 for bodies that contain the
// SKU as a JSON string. An empty SKU turns this off.
func (f *Receiver) SetRejectSKU(sku string) {
	f.mu.Lock()
	f.rejectSKU = sku
	f.mu.Unlock()
}

// SetDown makes the receiver answer 503 to every request, or stops that.
func (f *Receiver) SetDown(down bool) {
	f.mu.Lock()
	f.down = down
	f.mu.Unlock()
}

// SetSecret makes the receiver require a valid signature on one path.
// Requests with a missing, wrong or old signature get 401.
func (f *Receiver) SetSecret(path, secret string) {
	f.mu.Lock()
	if f.secrets == nil {
		f.secrets = map[string]string{}
	}
	f.secrets[path] = secret
	f.mu.Unlock()
}

// Stats returns a copy of the counters.
func (f *Receiver) Stats() Stats {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stats
}

func (f *Receiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	key := r.Header.Get("Idempotency-Key")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stats.Attempts++
	secret, signed := f.secrets[r.URL.Path]
	if signed {
		if err := sign.Verify(secret, r.Header, body, time.Now(), signatureWindow); err != nil {
			f.stats.BadSignatures++
			http.Error(w, "bad signature: "+err.Error(), http.StatusUnauthorized)
			return
		}
		f.stats.Verified++
	}
	switch {
	case key == "":
		http.Error(w, "missing Idempotency-Key", http.StatusBadRequest)
	case f.down:
		f.stats.Failures++
		http.Error(w, "receiver is down", http.StatusServiceUnavailable)
	case f.rnd.Float64() < f.failRate:
		f.stats.Failures++
		http.Error(w, "simulated outage", http.StatusServiceUnavailable)
	case f.rejectSKU != "" && bytes.Contains(body, []byte(`"`+f.rejectSKU+`"`)):
		f.stats.Rejects++
		http.Error(w, "unknown SKU", http.StatusUnprocessableEntity)
	default:
		k := r.URL.Path + " " + key
		if f.accepted[k] == 0 {
			f.stats.Unique++
		} else {
			f.stats.Duplicates++
		}
		f.accepted[k]++
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"status":"accepted"}`)
	}
}
