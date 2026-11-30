package relay

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"eventrelay/internal/sign"
)

// startRelay starts a relay on a temp directory. Register servers with
// t.Cleanup before you call it: cleanups run in reverse, so the relay
// stops first and the servers close after it.
func startRelay(t *testing.T, targets []Target, mod func(*Config)) *Relay {
	t.Helper()
	cfg := Config{
		DataDir: t.TempDir(), Targets: targets, Workers: 2, MaxAttempts: 5,
		BaseBackoff: 5 * time.Millisecond, MaxBackoff: 20 * time.Millisecond,
		Timeout: 2 * time.Second, PollInterval: 5 * time.Millisecond,
	}
	if mod != nil {
		mod(&cfg)
	}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	r.Start()
	t.Cleanup(func() { stop(t, r) })
	return r
}

// recorderServer is newRecorder with the server closed at the end of the test.
func recorderServer(t *testing.T, respond func(string, int) int) (*recorder, *httptest.Server) {
	t.Helper()
	rc, srv := newRecorder(respond)
	t.Cleanup(srv.Close)
	return rc, srv
}

func typed(id, typ string) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"event_type":%q,"id":%q}`, typ, id))
}

func TestRoutingByEventType(t *testing.T) {
	all, sAll := recorderServer(t, nil)
	ship, sShip := recorderServer(t, nil)
	shipped, sShipped := recorderServer(t, nil)
	r := startRelay(t, []Target{
		{Name: "all", URL: sAll.URL},
		{Name: "ship", URL: sShip.URL, EventTypes: []string{"shipment.*"}},
		{Name: "shipped", URL: sShipped.URL, EventTypes: []string{"shipment.shipped"}},
	}, nil)

	events := []struct {
		key  string
		body json.RawMessage
		want [3]int // deliveries to all, ship, shipped
	}{
		{"E1", typed("E1", "shipment.created"), [3]int{1, 1, 0}},
		{"E2", typed("E2", "shipment.shipped"), [3]int{1, 1, 1}},
		{"E3", typed("E3", "inventory.adjusted"), [3]int{1, 0, 0}},
		{"E4", json.RawMessage(`{"id":"E4"}`), [3]int{1, 0, 0}}, // no type
	}
	if got := r.route(events[1].body); !reflect.DeepEqual(got, []string{"all", "ship", "shipped"}) {
		t.Errorf("route = %v", got)
	}
	total := 0
	for _, e := range events {
		if _, dup, err := r.Ingest(e.key, e.body); err != nil || dup {
			t.Fatalf("ingest %s: dup=%v err=%v", e.key, dup, err)
		}
		total += e.want[0] + e.want[1] + e.want[2]
	}
	waitFor(t, "all routed deliveries", func() bool { return r.Snapshot().Delivered == int64(total) })
	time.Sleep(30 * time.Millisecond) // a wrong extra delivery would show up now
	for _, e := range events {
		got := [3]int{all.count(e.key), ship.count(e.key), shipped.count(e.key)}
		if got != e.want {
			t.Errorf("%s: deliveries all/ship/shipped = %v, want %v", e.key, got, e.want)
		}
	}
	if s := r.Snapshot(); s.Delivered != int64(total) || s.Pending != 0 || s.Unrouted != 0 {
		t.Errorf("stats = %+v", s)
	}
}

func TestUnroutedEventIsRecordedNotQueued(t *testing.T) {
	rc, srv := recorderServer(t, nil)
	r := startRelay(t, []Target{{Name: "ship", URL: srv.URL, EventTypes: []string{"shipment.*"}}}, nil)

	if _, dup, err := r.Ingest("DEMO-INV-1", typed("DEMO-INV-1", "inventory.adjusted")); err != nil || dup {
		t.Fatalf("ingest: dup=%v err=%v", dup, err)
	}
	if s := r.Snapshot(); s.Received != 1 || s.Unrouted != 1 || s.Pending != 0 {
		t.Errorf("stats = %+v", s)
	}
	if _, dup, _ := r.Ingest("DEMO-INV-1", typed("DEMO-INV-1", "inventory.adjusted")); !dup {
		t.Error("a resent unrouted event was not deduplicated")
	}
	time.Sleep(30 * time.Millisecond)
	if rc.total() != 0 {
		t.Errorf("receiver got %d calls, want 0", rc.total())
	}
}

// capture records every request that reaches a path.
type capture struct {
	h    http.Header
	body []byte
}

func TestSignedTargetSendsValidSignatureOnEveryAttempt(t *testing.T) {
	const secret = "demo-secret-not-real"
	var mu sync.Mutex
	got := map[string][]capture{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		b, _ := io.ReadAll(req.Body)
		mu.Lock()
		got[req.URL.Path] = append(got[req.URL.Path], capture{req.Header.Clone(), b})
		first := len(got[req.URL.Path]) == 1
		mu.Unlock()
		if first && req.URL.Path == "/signed" {
			w.WriteHeader(http.StatusServiceUnavailable) // force one retry
		}
	}))
	t.Cleanup(srv.Close)
	r := startRelay(t, []Target{
		{Name: "signed", URL: srv.URL + "/signed", Secret: secret},
		{Name: "plain", URL: srv.URL + "/plain"},
	}, nil)

	body := payload("DEMO-SIG-1")
	r.Ingest("DEMO-SIG-1", body)
	waitFor(t, "both deliveries", func() bool { return r.Snapshot().Delivered == 2 })

	mu.Lock()
	defer mu.Unlock()
	if n := len(got["/signed"]); n != 2 {
		t.Fatalf("signed target got %d requests, want 2 (one retry)", n)
	}
	for i, c := range got["/signed"] {
		if err := sign.Verify(secret, c.h, c.body, time.Now(), time.Minute); err != nil {
			t.Errorf("attempt %d: %v", i+1, err)
		}
		if sign.Verify("wrong-secret", c.h, c.body, time.Now(), time.Minute) == nil {
			t.Errorf("attempt %d: accepted with the wrong secret", i+1)
		}
		if string(c.body) != string(body) {
			t.Errorf("attempt %d: body changed", i+1)
		}
	}
	p := got["/plain"][0]
	if p.h.Get(sign.SignatureHeader) != "" || p.h.Get(sign.TimestampHeader) != "" {
		t.Error("unsigned target got signature headers")
	}
}

func TestBreakerOpensHoldsCallsAndRecovers(t *testing.T) {
	var healthy atomic.Bool
	rc, srv := recorderServer(t, func(string, int) int {
		if healthy.Load() {
			return http.StatusOK
		}
		return http.StatusServiceUnavailable
	})
	r := startRelay(t, []Target{{
		Name: "wms", URL: srv.URL, MaxConcurrent: 1,
		BreakerFailures: 3, BreakerCooldown: Duration(500 * time.Millisecond),
	}}, nil)
	for i := 1; i <= 5; i++ {
		k := fmt.Sprintf("DEMO-BRK-%d", i)
		r.Ingest(k, payload(k))
	}

	waitFor(t, "breaker to open", func() bool { return r.Targets()[0].Breaker == "open" })
	// One call at a time, so exactly three failed calls opened the breaker.
	if n := rc.total(); n != 3 {
		t.Errorf("calls when the breaker opened = %d, want 3", n)
	}
	time.Sleep(100 * time.Millisecond) // well inside the cooldown
	if n := rc.total(); n != 3 {
		t.Errorf("calls during the cooldown = %d, want 3", n)
	}
	// Held jobs wait. They do not use up attempts, so none is dead.
	if s := r.Snapshot(); s.Dead != 0 || s.Pending != 5 {
		t.Errorf("stats during the cooldown = %+v", s)
	}

	healthy.Store(true)
	waitFor(t, "all jobs delivered after the probe", func() bool { return r.Snapshot().Delivered == 5 })
	st := r.Targets()[0]
	if st.Breaker != "closed" || st.BreakerOpens < 1 {
		t.Errorf("target status = %+v", st)
	}
	if s := r.Snapshot(); s.Dead != 0 {
		t.Errorf("dead = %d, want 0", s.Dead)
	}
}

func TestBreakerIgnoresRejectedEvents(t *testing.T) {
	_, srv := recorderServer(t, func(string, int) int { return http.StatusUnprocessableEntity })
	r := startRelay(t, []Target{{Name: "wms", URL: srv.URL, BreakerFailures: 2}}, nil)
	for i := 1; i <= 4; i++ {
		k := fmt.Sprintf("DEMO-REJ-%d", i)
		r.Ingest(k, payload(k))
	}
	waitFor(t, "four dead letters", func() bool { return r.Snapshot().Dead == 4 })
	if st := r.Targets()[0]; st.Breaker != "closed" || st.BreakerOpens != 0 {
		t.Errorf("a 422 answer opened the breaker: %+v", st)
	}
}

func TestMaxConcurrentCapsCallsInFlight(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	open := func() { once.Do(func() { close(release) }) }
	var mu sync.Mutex
	cur, peak := 0, 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		mu.Lock()
		cur++
		peak = max(peak, cur)
		mu.Unlock()
		<-release
		mu.Lock()
		cur--
		mu.Unlock()
	}))
	t.Cleanup(srv.Close)
	r := startRelay(t, []Target{{Name: "wms", URL: srv.URL, MaxConcurrent: 2}}, func(c *Config) { c.Workers = 6 })
	t.Cleanup(open) // runs first: frees the blocked handlers before the relay stops

	for i := 1; i <= 6; i++ {
		k := fmt.Sprintf("DEMO-CON-%d", i)
		r.Ingest(k, payload(k))
	}
	waitFor(t, "two calls in flight", func() bool { mu.Lock(); defer mu.Unlock(); return cur == 2 })
	time.Sleep(100 * time.Millisecond) // a third call would arrive in this time
	mu.Lock()
	inFlight, p := cur, peak
	mu.Unlock()
	if inFlight != 2 || p != 2 {
		t.Errorf("in flight = %d, peak = %d, want 2 and 2", inFlight, p)
	}
	if st := r.Targets()[0]; st.InFlight != 2 {
		t.Errorf("status in_flight = %d, want 2", st.InFlight)
	}

	open()
	waitFor(t, "all deliveries", func() bool { return r.Snapshot().Delivered == 6 })
	mu.Lock()
	defer mu.Unlock()
	if peak != 2 {
		t.Errorf("peak = %d after release, want 2", peak)
	}
}

func TestRateLimitSpacesCalls(t *testing.T) {
	_, srv := recorderServer(t, nil)
	r := startRelay(t, []Target{{Name: "wms", URL: srv.URL, RatePerSec: 20, Burst: 1}}, nil)
	start := time.Now()
	for i := 1; i <= 5; i++ {
		k := fmt.Sprintf("DEMO-RATE-%d", i)
		r.Ingest(k, payload(k))
	}
	waitFor(t, "five deliveries", func() bool { return r.Snapshot().Delivered == 5 })
	// One call goes at once. The other four wait 50ms each: 200ms in all.
	if el := time.Since(start); el < 150*time.Millisecond {
		t.Errorf("five calls took %v at 20 per second, want at least 150ms", el)
	}
	if s := r.Snapshot(); s.Retries != 0 || s.Attempts != 5 {
		t.Errorf("waiting for the limit used attempts: %+v", s)
	}
}

// adminView is the part of a job that the admin tests read.
type adminView struct {
	ID        string          `json:"id"`
	EventID   string          `json:"event_id"`
	Target    string          `json:"target"`
	State     string          `json:"state"`
	Attempts  int             `json:"attempts"`
	LastError string          `json:"last_error"`
	Payload   json.RawMessage `json:"payload"`
}

type adminList struct {
	Total  int         `json:"total"`
	Count  int         `json:"count"`
	Events []adminView `json:"events"`
}

func getBody(t *testing.T, url string) (int, []byte) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func getList(t *testing.T, url string) adminList {
	t.Helper()
	code, b := getBody(t, url)
	if code != 200 {
		t.Fatalf("GET %s: %d %s", url, code, b)
	}
	var l adminList
	if err := json.Unmarshal(b, &l); err != nil {
		t.Fatalf("GET %s: %v\n%s", url, err, b)
	}
	return l
}

func TestAdminListAndInspect(t *testing.T) {
	_, okSrv := recorderServer(t, nil)
	_, badSrv := recorderServer(t, func(string, int) int { return http.StatusUnprocessableEntity })
	_, downSrv := recorderServer(t, func(string, int) int { return http.StatusServiceUnavailable })
	r := startRelay(t, []Target{
		{Name: "bad", URL: badSrv.URL},
		{Name: "down", URL: downSrv.URL, Secret: "s3cret-value", EventTypes: []string{"shipment.*"}, RatePerSec: 2.5},
		{Name: "ok", URL: okSrv.URL},
	}, func(c *Config) { c.BaseBackoff, c.MaxBackoff = time.Hour, time.Hour }) // a failed job stays pending
	api := httptest.NewServer(r.Handler())
	t.Cleanup(api.Close)

	r.Ingest("DEMO-ADM-1", typed("DEMO-ADM-1", "shipment.created"))
	waitFor(t, "one delivered, one dead, one retrying", func() bool {
		s := r.Snapshot()
		return s.Delivered == 1 && s.Dead == 1 && s.Retries == 1
	})
	eventID := EventID("DEMO-ADM-1")

	// List pending jobs: only the 503 target, one attempt used, no payload.
	l := getList(t, api.URL+"/admin/events?state=pending")
	if l.Total != 1 || l.Count != 1 || l.Events[0].Target != "down" || l.Events[0].State != "pending" ||
		l.Events[0].Attempts != 1 || !strings.Contains(l.Events[0].LastError, "503") || len(l.Events[0].Payload) != 0 {
		t.Errorf("pending list = %+v", l)
	}
	// List dead jobs.
	l = getList(t, api.URL+"/admin/events?state=dead")
	if l.Total != 1 || l.Events[0].Target != "bad" || l.Events[0].State != "dead" || !strings.Contains(l.Events[0].LastError, "422") {
		t.Errorf("dead list = %+v", l)
	}
	// Default state is all. Filters and the limit work.
	if l = getList(t, api.URL+"/admin/events"); l.Total != 2 {
		t.Errorf("all list total = %d, want 2", l.Total)
	}
	if l = getList(t, api.URL+"/admin/events?target=bad"); l.Total != 1 || l.Events[0].Target != "bad" {
		t.Errorf("target filter = %+v", l)
	}
	if l = getList(t, api.URL+"/admin/events?limit=1"); l.Total != 2 || l.Count != 1 {
		t.Errorf("limit = %+v", l)
	}
	if l = getList(t, api.URL+"/admin/events?target=nobody"); l.Total != 0 || l.Events == nil {
		t.Errorf("empty list should be [] with total 0: %+v", l)
	}
	for _, bad := range []string{"state=done", "limit=abc", "limit=0", "limit=-3"} {
		if code, _ := getBody(t, api.URL+"/admin/events?"+bad); code != 400 {
			t.Errorf("?%s: status %d, want 400", bad, code)
		}
	}

	// Inspect by job ID: the payload is there.
	l = getList(t, api.URL+"/admin/events/"+eventID+"__down")
	if l.Count != 1 || l.Events[0].State != "pending" || !strings.Contains(string(l.Events[0].Payload), "DEMO-ADM-1") {
		t.Errorf("inspect by job ID = %+v", l)
	}
	// Inspect by event ID: the pending job and the dead job. The delivered job is gone.
	l = getList(t, api.URL+"/admin/events/"+eventID)
	if l.Count != 2 || l.Events[0].EventID != eventID || l.Events[1].EventID != eventID {
		t.Errorf("inspect by event ID = %+v", l)
	}
	if code, _ := getBody(t, api.URL+"/admin/events/nothing-here"); code != 404 {
		t.Errorf("unknown ID: status %d, want 404", code)
	}

	// Targets: settings and state, and never the secret.
	code, b := getBody(t, api.URL+"/admin/targets")
	if code != 200 || strings.Contains(string(b), "s3cret-value") {
		t.Fatalf("targets: %d, secret leaked or request failed:\n%s", code, b)
	}
	var ts []TargetStatus
	if err := json.Unmarshal(b, &ts); err != nil || len(ts) != 3 {
		t.Fatalf("targets: %v\n%s", err, b)
	}
	byName := map[string]TargetStatus{}
	for _, s := range ts {
		byName[s.Name] = s
	}
	if d := byName["down"]; !d.Signed || d.Burst != 3 || d.RatePerSec != 2.5 || !reflect.DeepEqual(d.EventTypes, []string{"shipment.*"}) {
		t.Errorf("down = %+v", d)
	}
	if o := byName["ok"]; o.Signed || o.Breaker != "off" || !reflect.DeepEqual(o.EventTypes, []string{"*"}) {
		t.Errorf("ok = %+v", o)
	}
}

func TestMetricsHaveLatencyHistogramAndBreakerLines(t *testing.T) {
	_, srv := recorderServer(t, nil)
	r := startRelay(t, []Target{
		{Name: "wms", URL: srv.URL},
		{Name: "billing", URL: srv.URL, BreakerFailures: 5},
	}, nil)
	api := httptest.NewServer(r.Handler())
	t.Cleanup(api.Close)
	for i := 1; i <= 3; i++ {
		k := fmt.Sprintf("DEMO-MET-%d", i)
		r.Ingest(k, payload(k))
	}
	waitFor(t, "six deliveries", func() bool { return r.Snapshot().Delivered == 6 })

	_, b := getBody(t, api.URL+"/metrics")
	text := string(b)
	for _, want := range []string{
		"# TYPE relay_delivery_latency_seconds histogram\n",
		`relay_delivery_latency_seconds_count{target="wms"} 3` + "\n",
		`relay_delivery_latency_seconds_count{target="billing"} 3` + "\n",
		`relay_delivery_latency_seconds_bucket{target="wms",le="+Inf"} 3` + "\n",
		`relay_breaker_state{target="billing"} 0` + "\n",
		`relay_breaker_opens_total{target="billing"} 0` + "\n",
		"relay_events_unrouted_total 0\n",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("metrics lack %q", want)
		}
	}
	if strings.Contains(text, `relay_breaker_state{target="wms"}`) {
		t.Error("a target without a breaker has breaker lines")
	}

	// The buckets of one target never decrease, and the last one holds all calls.
	var vals []int
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, `relay_delivery_latency_seconds_bucket{target="wms",`) {
			n, err := strconv.Atoi(line[strings.LastIndex(line, " ")+1:])
			if err != nil {
				t.Fatalf("bad bucket line %q", line)
			}
			vals = append(vals, n)
		}
	}
	if len(vals) != len(latencyBuckets)+1 {
		t.Fatalf("got %d bucket lines, want %d", len(vals), len(latencyBuckets)+1)
	}
	for i := 1; i < len(vals); i++ {
		if vals[i] < vals[i-1] {
			t.Errorf("bucket %d (%d) is below bucket %d (%d)", i, vals[i], i-1, vals[i-1])
		}
	}
	if vals[len(vals)-1] != 3 {
		t.Errorf("last bucket = %d, want 3", vals[len(vals)-1])
	}
}

func TestEventResponseCountsRoutedTargets(t *testing.T) {
	_, srv := recorderServer(t, nil)
	r := startRelay(t, []Target{
		{Name: "all", URL: srv.URL},
		{Name: "ship", URL: srv.URL, EventTypes: []string{"shipment.*"}},
	}, nil)
	api := httptest.NewServer(r.Handler())
	t.Cleanup(api.Close)

	post := func(key, body string) string {
		req, _ := http.NewRequest(http.MethodPost, api.URL+"/events", strings.NewReader(body))
		req.Header.Set("Idempotency-Key", key)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}
	if got := post("DEMO-R-1", `{"event_type":"shipment.created"}`); !strings.Contains(got, `"targets":2`) {
		t.Errorf("shipment event: %s", got)
	}
	if got := post("DEMO-R-2", `{"event_type":"inventory.adjusted"}`); !strings.Contains(got, `"targets":1`) {
		t.Errorf("inventory event: %s", got)
	}
}
