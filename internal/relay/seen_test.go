package relay

import (
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// markSeen writes a seen marker for key and sets its modification time to
// age in the past.
func markSeen(t *testing.T, dir, key string, age time.Duration) {
	t.Helper()
	s, err := OpenStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.MarkSeen(EventID(key)); err != nil {
		t.Fatal(err)
	}
	when := time.Now().Add(-age)
	if err := os.Chtimes(filepath.Join(dir, stateSeen, EventID(key)), when, when); err != nil {
		t.Fatal(err)
	}
}

func seenTTL(ttl time.Duration) func(*Config) {
	return func(c *Config) { c.SeenTTL = ttl }
}

func TestSeenTTLRemovesOldMarker(t *testing.T) {
	dir := t.TempDir()
	markSeen(t, dir, "DEMO-OLD-1", 48*time.Hour)
	r := newRelay(t, dir, map[string]string{"wms": "http://localhost:1/in"}, seenTTL(24*time.Hour))
	if r.store.Seen(EventID("DEMO-OLD-1")) {
		t.Error("marker older than the TTL is still there after start")
	}
	if dirCount(t, dir, stateSeen) != 0 {
		t.Errorf("seen directory has %d files, want 0", dirCount(t, dir, stateSeen))
	}
}

func TestSeenTTLKeepsNewMarker(t *testing.T) {
	dir := t.TempDir()
	markSeen(t, dir, "DEMO-NEW-1", time.Hour)
	r := newRelay(t, dir, map[string]string{"wms": "http://localhost:1/in"}, seenTTL(24*time.Hour))
	if !r.store.Seen(EventID("DEMO-NEW-1")) {
		t.Fatal("marker newer than the TTL was removed")
	}
	// Duplicate detection across a restart still works with a TTL.
	if _, dup, err := r.Ingest("DEMO-NEW-1", payload("DEMO-NEW-1")); err != nil || !dup {
		t.Errorf("dup=%v err=%v, want a duplicate", dup, err)
	}
	if s := r.Snapshot(); s.SeenPruned != 0 {
		t.Errorf("seen pruned = %d, want 0", s.SeenPruned)
	}
}

func TestSeenTTLZeroPrunesNothing(t *testing.T) {
	dir := t.TempDir()
	markSeen(t, dir, "DEMO-OLD-2", 24*365*time.Hour)
	r := newRelay(t, dir, map[string]string{"wms": "http://localhost:1/in"}, nil)
	if !r.store.Seen(EventID("DEMO-OLD-2")) {
		t.Error("TTL 0 removed a marker")
	}
	if s := r.Snapshot(); s.SeenPruned != 0 {
		t.Errorf("seen pruned = %d, want 0", s.SeenPruned)
	}
}

func TestSeenPrunedCountMatchesMetric(t *testing.T) {
	dir := t.TempDir()
	for _, k := range []string{"DEMO-OLD-3", "DEMO-OLD-4", "DEMO-OLD-5"} {
		markSeen(t, dir, k, 3*time.Hour)
	}
	markSeen(t, dir, "DEMO-NEW-2", time.Minute)
	r := newRelay(t, dir, map[string]string{"wms": "http://localhost:1/in"}, seenTTL(time.Hour))
	if s := r.Snapshot(); s.SeenPruned != 3 {
		t.Errorf("seen pruned = %d, want 3", s.SeenPruned)
	}
	if n := dirCount(t, dir, stateSeen); n != 1 {
		t.Errorf("seen directory has %d files, want 1", n)
	}
	api := httptest.NewServer(r.Handler())
	t.Cleanup(api.Close)
	_, b := getBody(t, api.URL+"/metrics")
	if !strings.Contains(string(b), "# TYPE relay_seen_pruned_total counter\nrelay_seen_pruned_total 3\n") {
		t.Errorf("metrics lack relay_seen_pruned_total 3:\n%s", b)
	}
}

func TestPrunedKeyIsNewEvent(t *testing.T) {
	dir := t.TempDir()
	markSeen(t, dir, "DEMO-OLD-6", 48*time.Hour)
	r := newRelay(t, dir, map[string]string{"wms": "http://localhost:1/in"}, seenTTL(24*time.Hour))
	if _, dup, err := r.Ingest("DEMO-OLD-6", payload("DEMO-OLD-6")); err != nil || dup {
		t.Fatalf("dup=%v err=%v, want a new event", dup, err)
	}
	if s := r.Snapshot(); s.Received != 1 || s.Duplicates != 0 || s.Pending != 1 {
		t.Errorf("stats = %+v", s)
	}
	// The new event wrote a new marker, so a resend is a duplicate again.
	if _, dup, _ := r.Ingest("DEMO-OLD-6", payload("DEMO-OLD-6")); !dup {
		t.Error("resend after the new marker is not a duplicate")
	}
}

func TestSeenTTLPrunesFromSchedulerLoop(t *testing.T) {
	dir := t.TempDir()
	r := newRelay(t, dir, map[string]string{"wms": "http://localhost:1/in"}, seenTTL(time.Hour))
	markSeen(t, dir, "DEMO-OLD-7", 2*time.Hour)
	// Make the last prune more than an hour old, so the next tick prunes.
	r.lastPrune = time.Now().Add(-2 * seenPruneEvery)
	r.Start()
	t.Cleanup(func() { stop(t, r) })
	waitFor(t, "prune from the scheduler", func() bool { return r.Snapshot().SeenPruned == 1 })
	if r.store.Seen(EventID("DEMO-OLD-7")) {
		t.Error("marker is still there")
	}
}
