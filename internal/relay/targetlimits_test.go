package relay

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestTargetTimeoutAndAttemptsOverride(t *testing.T) {
	// The receiver answers after 150ms. The target timeout of 30ms is
	// shorter, so the request fails; the global timeout is 2s.
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		select {
		case <-req.Context().Done():
		case <-time.After(150 * time.Millisecond):
		}
	}))
	t.Cleanup(slow.Close)
	r, err := New(Config{
		DataDir: t.TempDir(), Timeout: 2 * time.Second,
		Targets: []Target{{Name: "slow", URL: slow.URL, Timeout: Duration(30 * time.Millisecond)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	j := &Job{ID: "x__slow", EventID: "x", IdempotencyKey: "DEMO-TO-1", Target: "slow", Payload: payload("DEMO-TO-1")}
	start := time.Now()
	permanent, _, err := r.post(j)
	if !errors.Is(err, context.DeadlineExceeded) || permanent {
		t.Errorf("permanent=%v err=%v, want a retryable timeout", permanent, err)
	}
	if took := time.Since(start); took >= time.Second {
		t.Errorf("post took %v; the target timeout was not used", took)
	}

	// max_attempts 2 dead-letters after two calls, while the global value is 5.
	rc, srv := recorderServer(t, func(string, int) int { return http.StatusServiceUnavailable })
	r2 := startRelay(t, []Target{{Name: "wms", URL: srv.URL, MaxAttempts: 2}}, nil)
	if _, _, err := r2.Ingest("DEMO-MA-1", payload("DEMO-MA-1")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "dead letter", func() bool { return r2.Snapshot().Dead == 1 })
	if n := rc.count("DEMO-MA-1"); n != 2 {
		t.Errorf("receiver saw %d calls, want 2", n)
	}
}

func TestTargetZeroUsesGlobalValues(t *testing.T) {
	rc, srv := recorderServer(t, func(string, int) int { return http.StatusServiceUnavailable })
	r := startRelay(t, []Target{{Name: "wms", URL: srv.URL}}, func(c *Config) { c.MaxAttempts = 3 })
	if _, _, err := r.Ingest("DEMO-MA-2", payload("DEMO-MA-2")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "dead letter", func() bool { return r.Snapshot().Dead == 1 })
	if n := rc.count("DEMO-MA-2"); n != 3 {
		t.Errorf("receiver saw %d calls, want the global 3", n)
	}
	st := r.Targets()[0]
	if st.MaxAttempts != 3 || st.Timeout != Duration(2*time.Second) {
		t.Errorf("status = %+v, want the global values", st)
	}
	if got := r.targets["wms"].timeout(r.cfg.Timeout); got != 2*time.Second {
		t.Errorf("timeout = %v, want the global 2s", got)
	}
}

func TestTargetNegativeTimeoutOrAttemptsIsError(t *testing.T) {
	for name, tg := range map[string]Target{
		"negative timeout":      {Name: "wms", URL: "http://localhost:1/in", Timeout: Duration(-time.Second)},
		"negative max_attempts": {Name: "wms", URL: "http://localhost:1/in", MaxAttempts: -1},
	} {
		_, err := New(Config{DataDir: t.TempDir(), Targets: []Target{tg}})
		if err == nil || !strings.Contains(err.Error(), "must not be negative") {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	// The config file reads both fields.
	got, err := LoadTargets(writeFile(t, `{"targets":[{"name":"wms","url":"http://localhost:1/in","timeout":"250ms","max_attempts":3}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if got[0].Timeout != Duration(250*time.Millisecond) || got[0].MaxAttempts != 3 {
		t.Errorf("loaded %+v", got[0])
	}
	if _, err := LoadTargets(writeFile(t, `{"targets":[{"name":"wms","url":"http://h/","timeout":5}]}`)); err == nil {
		t.Error("timeout as a number: no error")
	}
}

func TestAdminTargetsShowsTimeoutAndAttempts(t *testing.T) {
	r := newRelay(t, t.TempDir(), nil, func(c *Config) {
		c.Targets = []Target{
			{Name: "fast", URL: "http://localhost:1/in", Timeout: Duration(250 * time.Millisecond), MaxAttempts: 3},
			{Name: "plain", URL: "http://localhost:2/in"},
		}
	})
	api := httptest.NewServer(r.Handler())
	t.Cleanup(api.Close)
	code, b := getBody(t, api.URL+"/admin/targets")
	if code != 200 {
		t.Fatalf("status %d: %s", code, b)
	}
	var got []struct {
		Name        string `json:"name"`
		Timeout     string `json:"timeout"`
		MaxAttempts int    `json:"max_attempts"`
	}
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d targets: %s", len(got), b)
	}
	// newRelay sets the global values to 2s and 5 attempts.
	if g := got[0]; g.Name != "fast" || g.Timeout != "250ms" || g.MaxAttempts != 3 {
		t.Errorf("fast = %+v", g)
	}
	if g := got[1]; g.Name != "plain" || g.Timeout != "2s" || g.MaxAttempts != 5 {
		t.Errorf("plain = %+v", g)
	}
}
