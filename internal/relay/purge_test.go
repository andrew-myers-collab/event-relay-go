package relay

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// saveDead writes one dead job for target wms, created age ago, and
// returns its ID.
func saveDead(t *testing.T, dir, key string, age time.Duration) string {
	t.Helper()
	s, err := OpenStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	created := time.Now().Add(-age).UTC()
	j := &Job{
		ID: EventID(key) + "__wms", EventID: EventID(key), IdempotencyKey: key, Target: "wms",
		Payload: payload(key), Attempts: 1, LastError: "HTTP 422 (not retryable)", CreatedAt: created,
	}
	if err := s.SaveJob(stateDead, j); err != nil {
		t.Fatal(err)
	}
	return j.ID
}

// purgeAPI starts the HTTP API of a relay on dir. The relay is not started.
func purgeAPI(t *testing.T, dir string) (*Relay, string) {
	t.Helper()
	r := newRelay(t, dir, map[string]string{"wms": "http://localhost:1/in"}, nil)
	api := httptest.NewServer(r.Handler())
	t.Cleanup(api.Close)
	return r, api.URL
}

func TestDeleteOneDeadJob(t *testing.T) {
	dir := t.TempDir()
	id := saveDead(t, dir, "DEMO-DEAD-1", time.Hour)
	saveDead(t, dir, "DEMO-DEAD-2", time.Hour)
	r, url := purgeAPI(t, dir)
	code, _, b := send(t, http.MethodDelete, url+"/dead/"+id, "", "")
	if code != 200 || strings.TrimSpace(b) != `{"deleted":1}` {
		t.Fatalf("DELETE: %d %s", code, b)
	}
	if s := r.Snapshot(); s.Dead != 1 || s.DeadPurged != 1 {
		t.Errorf("dead=%d purged=%d, want 1 and 1", s.Dead, s.DeadPurged)
	}
	if n := dirCount(t, dir, stateDead); n != 1 {
		t.Errorf("dead directory has %d files, want 1", n)
	}
	_, m := getBody(t, url+"/metrics")
	if !strings.Contains(string(m), "# TYPE relay_dead_purged_total counter\nrelay_dead_purged_total 1\n") {
		t.Errorf("metrics lack relay_dead_purged_total 1:\n%s", m)
	}
	// A second delete of the same ID finds nothing.
	if code, _, b := send(t, http.MethodDelete, url+"/dead/"+id, "", ""); code != 404 {
		t.Errorf("second DELETE: %d %s", code, b)
	}
}

func TestDeleteUnknownDeadJobIs404(t *testing.T) {
	dir := t.TempDir()
	savePending(t, dir, "wms") // a pending job is not in dead/
	pendingID := EventID("DEMO-ORPH-A") + "__wms"
	r, url := purgeAPI(t, dir)
	for _, id := range []string{"no-such-job", pendingID} {
		code, _, b := send(t, http.MethodDelete, url+"/dead/"+id, "", "")
		if code != 404 || !strings.Contains(b, "no dead job") {
			t.Errorf("DELETE /dead/%s: %d %s", id, code, b)
		}
	}
	// An ID that tries to leave dead/ is not found either.
	if code, _, b := send(t, http.MethodDelete, url+"/dead/..%5Cpending%5C"+pendingID, "", ""); code != 404 {
		t.Errorf("DELETE with a path in the ID: %d %s", code, b)
	}
	if ok, err := r.DeleteDead(`..\pending\` + pendingID); ok || err != nil {
		t.Errorf("DeleteDead with a path: ok=%v err=%v", ok, err)
	}
	if _, err := os.Stat(filepath.Join(dir, statePending, pendingID+".json")); err != nil {
		t.Errorf("pending job is gone: %v", err)
	}
	if s := r.Snapshot(); s.Pending != 1 || s.DeadPurged != 0 {
		t.Errorf("pending=%d purged=%d, want 1 and 0", s.Pending, s.DeadPurged)
	}
}

func TestPurgeDeadByAge(t *testing.T) {
	dir := t.TempDir()
	saveDead(t, dir, "DEMO-DEAD-3", 100*time.Hour)
	saveDead(t, dir, "DEMO-DEAD-4", 80*time.Hour)
	saveDead(t, dir, "DEMO-DEAD-5", time.Hour)
	r, url := purgeAPI(t, dir)
	code, _, b := send(t, http.MethodPost, url+"/dead/purge", "", `{"older_than":"72h"}`)
	if code != 200 || strings.TrimSpace(b) != `{"deleted":2}` {
		t.Fatalf("purge: %d %s", code, b)
	}
	if s := r.Snapshot(); s.Dead != 1 || s.DeadPurged != 2 {
		t.Errorf("dead=%d purged=%d, want 1 and 2", s.Dead, s.DeadPurged)
	}
	// Bad bodies change nothing.
	for _, body := range []string{"", `{}`, `{"older_than":"-1h"}`, `{"older_than":72}`, `{"older_than":"72h","x":1}`} {
		if code, _, b := send(t, http.MethodPost, url+"/dead/purge", "", body); code != 400 {
			t.Errorf("body %q: %d %s", body, code, b)
		}
	}
	if s := r.Snapshot(); s.Dead != 1 {
		t.Errorf("dead=%d after bad bodies, want 1", s.Dead)
	}
}

func TestPurgeDeadKeepsNewerAndPending(t *testing.T) {
	dir := t.TempDir()
	saveDead(t, dir, "DEMO-DEAD-6", 100*time.Hour)
	newer := saveDead(t, dir, "DEMO-DEAD-7", 10*time.Hour)
	savePending(t, dir, "wms")
	r := newRelay(t, dir, map[string]string{"wms": "http://localhost:1/in"}, nil)
	n, err := r.PurgeDead(24 * time.Hour)
	if err != nil || n != 1 {
		t.Fatalf("purge: n=%d err=%v, want 1", n, err)
	}
	dead, err := r.DeadLetters()
	if err != nil || len(dead) != 1 || dead[0].ID != newer {
		t.Errorf("dead after purge = %v (err %v), want only %s", dead, err, newer)
	}
	if s := r.Snapshot(); s.Pending != 1 || s.Dead != 1 {
		t.Errorf("pending=%d dead=%d, want 1 and 1", s.Pending, s.Dead)
	}
	if _, err := r.PurgeDead(-time.Hour); err == nil {
		t.Error("negative older_than: no error")
	}
}

func TestPurgeNeedsAdminToken(t *testing.T) {
	url := authAPI(t, demoAdminToken, demoIngestToken)
	code, h, b := send(t, http.MethodDelete, url+"/dead/no-such-job", "", "")
	checkUnauthorized(t, "DELETE /dead/{id}", code, h, b)
	code, h, b = send(t, http.MethodPost, url+"/dead/purge", "Bearer "+demoIngestToken, `{"older_than":"0s"}`)
	checkUnauthorized(t, "POST /dead/purge with the ingest token", code, h, b)

	admin := "Bearer " + demoAdminToken
	if code, _, b := send(t, http.MethodDelete, url+"/dead/no-such-job", admin, ""); code != 404 {
		t.Errorf("DELETE with token: %d %s", code, b)
	}
	if code, _, b := send(t, http.MethodPost, url+"/dead/purge", admin, `{"older_than":"0s"}`); code != 200 || strings.TrimSpace(b) != `{"deleted":0}` {
		t.Errorf("purge with token: %d %s", code, b)
	}
}
