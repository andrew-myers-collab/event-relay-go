package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// recorder is a test receiver. respond picks the status code from the key
// and the call number for that key (1-based).
type recorder struct {
	mu      sync.Mutex
	calls   map[string]int
	bodies  map[string]string
	respond func(key string, n int) int
}

func newRecorder(respond func(string, int) int) (*recorder, *httptest.Server) {
	rc := &recorder{calls: map[string]int{}, bodies: map[string]string{}, respond: respond}
	srv := httptest.NewServer(rc)
	return rc, srv
}

func (rc *recorder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	key := r.Header.Get("Idempotency-Key")
	rc.mu.Lock()
	rc.calls[key]++
	n := rc.calls[key]
	rc.bodies[key] = string(body)
	respond := rc.respond
	rc.mu.Unlock()
	code := 200
	if respond != nil {
		code = respond(key, n)
	}
	w.WriteHeader(code)
}

func (rc *recorder) count(key string) int {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.calls[key]
}

func (rc *recorder) total() int {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	n := 0
	for _, c := range rc.calls {
		n += c
	}
	return n
}

func (rc *recorder) setRespond(f func(string, int) int) {
	rc.mu.Lock()
	rc.respond = f
	rc.mu.Unlock()
}

func newRelay(t *testing.T, dir string, targets map[string]string, mod func(*Config)) *Relay {
	t.Helper()
	cfg := Config{
		DataDir: dir, Workers: 2, MaxAttempts: 5,
		BaseBackoff: 5 * time.Millisecond, MaxBackoff: 20 * time.Millisecond,
		Timeout: 2 * time.Second, PollInterval: 5 * time.Millisecond,
	}
	var names []string
	for n := range targets {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		cfg.Targets = append(cfg.Targets, Target{Name: n, URL: targets[n]})
	}
	if mod != nil {
		mod(&cfg)
	}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func stop(t *testing.T, r *Relay) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Shutdown(ctx); err != nil {
		t.Errorf("shutdown: %v", err)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func payload(key string) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"event_type":"shipment.created","shipment_id":%q,"sku":"DEMO-1001"}`, key))
}

func dirCount(t *testing.T, dir, state string) int {
	t.Helper()
	m, err := filepath.Glob(filepath.Join(dir, state, "*"))
	if err != nil {
		t.Fatal(err)
	}
	return len(m)
}

func TestBackoffGrowsCapsAndJitters(t *testing.T) {
	base, max := 100*time.Millisecond, time.Second
	cases := []struct {
		attempt int
		full    time.Duration
	}{{1, 100 * time.Millisecond}, {2, 200 * time.Millisecond}, {4, 800 * time.Millisecond}, {5, time.Second}, {200, time.Second}}
	for _, c := range cases {
		lo, hi := Backoff(c.attempt, base, max, 0), Backoff(c.attempt, base, max, 0.999999)
		if lo != c.full/2 {
			t.Errorf("attempt %d: min %v, want %v", c.attempt, lo, c.full/2)
		}
		if hi > c.full || hi < c.full*99/100 {
			t.Errorf("attempt %d: max %v, want about %v", c.attempt, hi, c.full)
		}
	}
}

func TestDeliversToAllTargetsWithIdempotencyKey(t *testing.T) {
	a, sa := newRecorder(nil)
	defer sa.Close()
	b, sb := newRecorder(nil)
	defer sb.Close()
	r := newRelay(t, t.TempDir(), map[string]string{"wms": sa.URL, "billing": sb.URL}, nil)
	r.Start()
	defer stop(t, r)

	keys := []string{"DEMO-SHP-1", "DEMO-SHP-2", "DEMO-SHP-3"}
	for _, k := range keys {
		if _, dup, err := r.Ingest(k, payload(k)); err != nil || dup {
			t.Fatalf("ingest %s: dup=%v err=%v", k, dup, err)
		}
	}
	waitFor(t, "6 deliveries", func() bool { return r.Snapshot().Delivered == 6 })
	for _, k := range keys {
		if a.count(k) != 1 || b.count(k) != 1 {
			t.Errorf("%s: wms=%d billing=%d, want 1 each", k, a.count(k), b.count(k))
		}
		a.mu.Lock()
		body := a.bodies[k]
		a.mu.Unlock()
		if body != string(payload(k)) {
			t.Errorf("%s: body %q", k, body)
		}
	}
	if s := r.Snapshot(); s.Pending != 0 || s.Retries != 0 {
		t.Errorf("stats = %+v", s)
	}
}

func TestRetriesWithBackoffThenSucceeds(t *testing.T) {
	rc, srv := newRecorder(func(_ string, n int) int {
		if n <= 2 {
			return http.StatusServiceUnavailable
		}
		return http.StatusOK
	})
	defer srv.Close()
	r := newRelay(t, t.TempDir(), map[string]string{"wms": srv.URL}, nil)
	r.Start()
	defer stop(t, r)

	r.Ingest("DEMO-SHP-9", payload("DEMO-SHP-9"))
	waitFor(t, "delivery", func() bool { return r.Snapshot().Delivered == 1 })
	if got := rc.count("DEMO-SHP-9"); got != 3 {
		t.Errorf("calls = %d, want 3", got)
	}
	if s := r.Snapshot(); s.Retries != 2 || s.Dead != 0 || s.Attempts != 3 {
		t.Errorf("stats = %+v", s)
	}
}

func TestDeduplicatesByIdempotencyKey(t *testing.T) {
	rc, srv := newRecorder(nil)
	defer srv.Close()
	dir := t.TempDir()
	r := newRelay(t, dir, map[string]string{"wms": srv.URL}, nil)
	r.Start()

	id1, dup1, _ := r.Ingest("DEMO-SHP-7", payload("DEMO-SHP-7"))
	id2, dup2, _ := r.Ingest("DEMO-SHP-7", payload("DEMO-SHP-7"))
	if dup1 || !dup2 || id1 != id2 {
		t.Fatalf("dup1=%v dup2=%v id1=%s id2=%s", dup1, dup2, id1, id2)
	}
	waitFor(t, "delivery", func() bool { return r.Snapshot().Delivered == 1 })
	if _, dup, _ := r.Ingest("DEMO-SHP-7", payload("DEMO-SHP-7")); !dup {
		t.Error("key not deduplicated after delivery")
	}
	stop(t, r)

	// The seen marker is on disk, so a restart still knows the key.
	r2 := newRelay(t, dir, map[string]string{"wms": srv.URL}, nil)
	if _, dup, _ := r2.Ingest("DEMO-SHP-7", payload("DEMO-SHP-7")); !dup {
		t.Error("key not deduplicated after restart")
	}
	time.Sleep(50 * time.Millisecond)
	if got := rc.count("DEMO-SHP-7"); got != 1 {
		t.Errorf("receiver calls = %d, want 1", got)
	}
	if got := r.Snapshot().Duplicates; got != 2 {
		t.Errorf("duplicates = %d, want 2", got)
	}
}

func TestPermanentErrorGoesStraightToDeadLetter(t *testing.T) {
	rc, srv := newRecorder(func(string, int) int { return http.StatusUnprocessableEntity })
	defer srv.Close()
	dir := t.TempDir()
	r := newRelay(t, dir, map[string]string{"wms": srv.URL}, nil)
	r.Start()
	defer stop(t, r)

	r.Ingest("DEMO-BAD-1", payload("DEMO-BAD-1"))
	waitFor(t, "dead letter", func() bool { return r.Snapshot().Dead == 1 })
	if got := rc.count("DEMO-BAD-1"); got != 1 {
		t.Errorf("calls = %d, want 1 (no retry on 422)", got)
	}
	dead, err := r.DeadLetters()
	if err != nil || len(dead) != 1 || !strings.Contains(dead[0].LastError, "422") {
		t.Fatalf("dead = %+v err = %v", dead, err)
	}
	if dirCount(t, dir, statePending) != 0 || dirCount(t, dir, stateDead) != 1 {
		t.Error("files not in the expected state directories")
	}
}

func TestRetryExhaustionThenReplay(t *testing.T) {
	rc, srv := newRecorder(func(string, int) int { return http.StatusServiceUnavailable })
	defer srv.Close()
	dir := t.TempDir()
	r := newRelay(t, dir, map[string]string{"wms": srv.URL}, func(c *Config) { c.MaxAttempts = 3 })
	r.Start()
	defer stop(t, r)

	r.Ingest("DEMO-SHP-5", payload("DEMO-SHP-5"))
	waitFor(t, "dead letter", func() bool { return r.Snapshot().Dead == 1 })
	if got := rc.count("DEMO-SHP-5"); got != 3 {
		t.Errorf("calls = %d, want 3", got)
	}

	rc.setRespond(nil) // the target is healthy again
	n, err := r.Replay(nil)
	if err != nil || n != 1 {
		t.Fatalf("replay n=%d err=%v", n, err)
	}
	waitFor(t, "delivery after replay", func() bool { return r.Snapshot().Delivered == 1 })
	if s := r.Snapshot(); s.Dead != 0 || s.Pending != 0 || s.Replayed != 1 {
		t.Errorf("stats = %+v", s)
	}
	if dirCount(t, dir, stateDead) != 0 || dirCount(t, dir, statePending) != 0 {
		t.Error("files left behind")
	}
}

func TestCrashRecoveryRedeliversPendingJobs(t *testing.T) {
	down, sDown := newRecorder(func(string, int) int { return http.StatusServiceUnavailable })
	defer sDown.Close()
	up, sUp := newRecorder(nil)
	defer sUp.Close()
	dir := t.TempDir()

	r1 := newRelay(t, dir, map[string]string{"wms": sDown.URL}, func(c *Config) { c.MaxAttempts = 1000 })
	r1.Start()
	keys := []string{"DEMO-SHP-21", "DEMO-SHP-22", "DEMO-SHP-23", "DEMO-SHP-24"}
	for _, k := range keys {
		r1.Ingest(k, payload(k))
	}
	waitFor(t, "failed attempts", func() bool { return down.total() >= 8 })

	// Simulate a crash: abandon the relay with no grace period, and leave
	// a torn temp file like an interrupted write would.
	dead, cancel := context.WithCancel(context.Background())
	cancel()
	r1.Shutdown(dead)
	torn := filepath.Join(dir, statePending, "x.json.123.tmp")
	if err := os.WriteFile(torn, []byte(`{"id":"half`), 0o644); err != nil {
		t.Fatal(err)
	}

	r2 := newRelay(t, dir, map[string]string{"wms": sUp.URL}, nil)
	if s := r2.Snapshot(); s.Recovered != 4 || s.Pending != 4 {
		t.Fatalf("after restart: %+v", s)
	}
	if _, err := os.Stat(torn); !os.IsNotExist(err) {
		t.Error("torn temp file not removed")
	}
	r2.Start()
	defer stop(t, r2)
	waitFor(t, "recovered deliveries", func() bool { return r2.Snapshot().Delivered == 4 })
	for _, k := range keys {
		if up.count(k) != 1 {
			t.Errorf("%s delivered %d times after restart, want 1", k, up.count(k))
		}
	}
	if dirCount(t, dir, statePending) != 0 {
		t.Error("pending directory not empty")
	}
}

func TestGracefulShutdownFinishesInFlight(t *testing.T) {
	started := make(chan struct{}, 1)
	rc, srv := newRecorder(func(string, int) int {
		started <- struct{}{}
		time.Sleep(200 * time.Millisecond)
		return http.StatusOK
	})
	defer srv.Close()
	dir := t.TempDir()
	r := newRelay(t, dir, map[string]string{"wms": srv.URL}, nil)
	r.Start()
	r.Ingest("DEMO-SHP-31", payload("DEMO-SHP-31"))
	<-started
	stop(t, r)
	if s := r.Snapshot(); s.Delivered != 1 || s.Pending != 0 {
		t.Errorf("stats = %+v", s)
	}
	if rc.count("DEMO-SHP-31") != 1 || dirCount(t, dir, statePending) != 0 {
		t.Error("in-flight job not finished before shutdown returned")
	}
	if _, _, err := r.Ingest("DEMO-SHP-32", payload("DEMO-SHP-32")); err != ErrShuttingDown {
		t.Errorf("ingest after shutdown: err = %v", err)
	}
}

func TestHTTPAPI(t *testing.T) {
	_, srv := newRecorder(nil)
	defer srv.Close()
	r := newRelay(t, t.TempDir(), map[string]string{"wms": srv.URL}, nil)
	r.Start()
	api := httptest.NewServer(r.Handler())
	defer api.Close()

	post := func(path, key, body string) (int, string) {
		req, _ := http.NewRequest(http.MethodPost, api.URL+path, strings.NewReader(body))
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	get := func(path string) (int, string) {
		resp, err := http.Get(api.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	if c, _ := post("/events", "", `{"x":1}`); c != 400 {
		t.Errorf("no key: %d", c)
	}
	if c, _ := post("/events", "K", `not json`); c != 400 {
		t.Errorf("bad json: %d", c)
	}
	if c, b := post("/events", "", `{"event_id":"DEMO-1","x":1}`); c != 202 || !strings.Contains(b, `"duplicate":false`) {
		t.Errorf("first post: %d %s", c, b)
	}
	if c, b := post("/events", "DEMO-1", `{"x":1}`); c != 200 || !strings.Contains(b, `"duplicate":true`) {
		t.Errorf("duplicate post: %d %s", c, b)
	}
	waitFor(t, "delivery", func() bool { return r.Snapshot().Delivered == 1 })
	if c, b := get("/healthz"); c != 200 || !strings.Contains(b, `"ok"`) {
		t.Errorf("healthz: %d %s", c, b)
	}
	if _, b := get("/metrics"); !strings.Contains(b, "relay_deliveries_succeeded_total 1\n") ||
		!strings.Contains(b, "relay_events_duplicate_total 1\n") {
		t.Errorf("metrics:\n%s", b)
	}
	if c, b := get("/dead"); c != 200 || strings.TrimSpace(b) != "[]" {
		t.Errorf("dead: %d %s", c, b)
	}
	if c, b := post("/dead/replay", "", ""); c != 200 || !strings.Contains(b, `"replayed":0`) {
		t.Errorf("replay: %d %s", c, b)
	}

	stop(t, r)
	if c, _ := get("/healthz"); c != 503 {
		t.Errorf("healthz while draining: %d", c)
	}
	if c, _ := post("/events", "DEMO-2", `{}`); c != 503 {
		t.Errorf("post while draining: %d", c)
	}
}
