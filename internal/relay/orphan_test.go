package relay

import (
	"bytes"
	"log"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

// savePending writes one pending job per target name, as an earlier run
// with another config would leave them.
func savePending(t *testing.T, dir string, targets ...string) {
	t.Helper()
	s, err := OpenStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i, name := range targets {
		key := "DEMO-ORPH-" + string(rune('A'+i))
		j := &Job{
			ID: EventID(key) + "__" + name, EventID: EventID(key), IdempotencyKey: key, Target: name,
			Payload: payload(key), NextAttemptAt: time.Now().UTC(), CreatedAt: time.Now().UTC(),
		}
		if err := s.SaveJob(statePending, j); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOrphanTargetsNoneWhenAllKnown(t *testing.T) {
	dir := t.TempDir()
	savePending(t, dir, "wms", "billing", "wms")
	var logs bytes.Buffer
	r := newRelay(t, dir, map[string]string{"wms": "http://localhost:1/in", "billing": "http://localhost:2/in"},
		func(c *Config) { c.Logger = log.New(&logs, "", 0) })
	if got := r.OrphanTargets(); len(got) != 0 {
		t.Errorf("orphans = %v, want none", got)
	}
	if strings.Contains(logs.String(), "WARNING") {
		t.Errorf("unexpected warning:\n%s", logs.String())
	}
}

func TestOrphanTargetsCountsPerName(t *testing.T) {
	dir := t.TempDir()
	savePending(t, dir, "old-wms", "old-wms", "erp-v1")
	var logs bytes.Buffer
	r := newRelay(t, dir, map[string]string{"wms": "http://localhost:1/in"},
		func(c *Config) { c.Logger = log.New(&logs, "", 0) })
	want := map[string]int{"old-wms": 2, "erp-v1": 1}
	if got := r.OrphanTargets(); !reflect.DeepEqual(got, want) {
		t.Errorf("orphans = %v, want %v", got, want)
	}
	for _, line := range []string{
		`WARNING   2 pending job(s) for target "old-wms", which is not configured`,
		`WARNING   1 pending job(s) for target "erp-v1", which is not configured`,
	} {
		if !strings.Contains(logs.String(), line) {
			t.Errorf("log lacks %q:\n%s", line, logs.String())
		}
	}
	// The dead-letter behavior does not change: the jobs fail when due.
	r.Start()
	t.Cleanup(func() { stop(t, r) })
	waitFor(t, "orphan jobs dead-lettered", func() bool { return r.Snapshot().Dead == 3 })
	if got := r.OrphanTargets(); len(got) != 0 {
		t.Errorf("orphans after dead letter = %v, want none", got)
	}
}

func TestOrphanGaugeMatches(t *testing.T) {
	dir := t.TempDir()
	savePending(t, dir, "wms", "old-wms", "old-wms", "erp-v1")
	r := newRelay(t, dir, map[string]string{"wms": "http://localhost:1/in"}, nil)
	total := 0
	for _, n := range r.OrphanTargets() {
		total += n
	}
	if s := r.Snapshot(); s.UnknownTarget != total || total != 3 {
		t.Errorf("unknown target gauge = %d, orphans total = %d, want 3", s.UnknownTarget, total)
	}
	api := httptest.NewServer(r.Handler())
	t.Cleanup(api.Close)
	_, b := getBody(t, api.URL+"/metrics")
	if !strings.Contains(string(b), "# TYPE relay_jobs_unknown_target gauge\nrelay_jobs_unknown_target 3\n") {
		t.Errorf("metrics lack relay_jobs_unknown_target 3:\n%s", b)
	}
}
