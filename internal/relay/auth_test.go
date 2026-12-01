package relay

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const (
	demoAdminToken  = "demo-admin-token-not-real"
	demoIngestToken = "demo-ingest-token-not-real"
)

// authAPI starts the HTTP API of a relay with the given tokens. The relay
// is not started: these tests check only the answers of the API.
func authAPI(t *testing.T, admin, ingest string) string {
	t.Helper()
	r := newRelay(t, t.TempDir(), map[string]string{"wms": "http://localhost:1/in"}, func(c *Config) {
		c.AdminToken, c.IngestToken = admin, ingest
	})
	api := httptest.NewServer(r.Handler())
	t.Cleanup(api.Close)
	return api.URL
}

// send makes one request. An empty auth sends no Authorization header.
func send(t *testing.T, method, url, auth, body string) (int, http.Header, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, string(b)
}

// checkUnauthorized checks the status, body and header of a 401 answer.
func checkUnauthorized(t *testing.T, what string, code int, h http.Header, body string) {
	t.Helper()
	if code != http.StatusUnauthorized {
		t.Errorf("%s: status %d, want 401", what, code)
	}
	if strings.TrimSpace(body) != `{"error":"unauthorized"}` {
		t.Errorf("%s: body %q", what, body)
	}
	if got := h.Get("WWW-Authenticate"); got != "Bearer" {
		t.Errorf("%s: WWW-Authenticate = %q, want Bearer", what, got)
	}
}

func TestAuthNoTokenAllowsAll(t *testing.T) {
	url := authAPI(t, "", "")
	for _, p := range []string{"/dead", "/admin/events", "/admin/targets"} {
		if code, _, b := send(t, http.MethodGet, url+p, "", ""); code != 200 {
			t.Errorf("GET %s: %d %s", p, code, b)
		}
	}
	if code, _, b := send(t, http.MethodPost, url+"/dead/replay", "", ""); code != 200 {
		t.Errorf("POST /dead/replay: %d %s", code, b)
	}
	if code, _, b := send(t, http.MethodPost, url+"/events", "", `{"event_id":"DEMO-AUTH-1"}`); code != 202 {
		t.Errorf("POST /events: %d %s", code, b)
	}
}

func TestAuthMissingHeaderIs401(t *testing.T) {
	url := authAPI(t, demoAdminToken, demoIngestToken)
	for _, p := range []string{"/dead", "/admin/events", "/admin/events/x", "/admin/targets"} {
		code, h, b := send(t, http.MethodGet, url+p, "", "")
		checkUnauthorized(t, "GET "+p, code, h, b)
	}
	code, h, b := send(t, http.MethodPost, url+"/dead/replay", "", "")
	checkUnauthorized(t, "POST /dead/replay", code, h, b)
	code, h, b = send(t, http.MethodPost, url+"/events", "", `{"event_id":"DEMO-AUTH-2"}`)
	checkUnauthorized(t, "POST /events", code, h, b)
}

func TestAuthWrongTokenIs401(t *testing.T) {
	url := authAPI(t, demoAdminToken, demoIngestToken)
	for _, auth := range []string{
		"Bearer wrong-token",
		"Bearer " + demoAdminToken + "x",
		"Bearer",
		"Basic " + demoAdminToken,
		demoAdminToken,
	} {
		code, h, b := send(t, http.MethodGet, url+"/admin/targets", auth, "")
		checkUnauthorized(t, "admin with "+auth, code, h, b)
	}
	code, h, b := send(t, http.MethodPost, url+"/events", "Bearer wrong-token", `{"event_id":"DEMO-AUTH-3"}`)
	checkUnauthorized(t, "POST /events", code, h, b)
}

func TestAuthRightTokenIs200(t *testing.T) {
	url := authAPI(t, demoAdminToken, demoIngestToken)
	admin := "Bearer " + demoAdminToken
	for _, p := range []string{"/dead", "/admin/events", "/admin/targets"} {
		if code, _, b := send(t, http.MethodGet, url+p, admin, ""); code != 200 {
			t.Errorf("GET %s: %d %s", p, code, b)
		}
	}
	if code, _, b := send(t, http.MethodPost, url+"/dead/replay", admin, ""); code != 200 {
		t.Errorf("POST /dead/replay: %d %s", code, b)
	}
	// The scheme name is not case sensitive.
	if code, _, b := send(t, http.MethodGet, url+"/admin/targets", "bearer "+demoAdminToken, ""); code != 200 {
		t.Errorf("lower-case scheme: %d %s", code, b)
	}
	body := `{"event_id":"DEMO-AUTH-4"}`
	if code, _, b := send(t, http.MethodPost, url+"/events", "Bearer "+demoIngestToken, body); code != 202 {
		t.Errorf("POST /events: %d %s", code, b)
	}
	if code, _, b := send(t, http.MethodPost, url+"/events", "Bearer "+demoIngestToken, body); code != 200 {
		t.Errorf("POST /events duplicate: %d %s", code, b)
	}
}

func TestAuthIngestTokenDoesNotOpenAdmin(t *testing.T) {
	url := authAPI(t, demoAdminToken, demoIngestToken)
	ingest := "Bearer " + demoIngestToken
	for _, p := range []string{"/dead", "/admin/events", "/admin/targets"} {
		code, h, b := send(t, http.MethodGet, url+p, ingest, "")
		checkUnauthorized(t, "GET "+p, code, h, b)
	}
	code, h, b := send(t, http.MethodPost, url+"/dead/replay", ingest, "")
	checkUnauthorized(t, "POST /dead/replay", code, h, b)
	// The admin token does not open ingest either.
	code, h, b = send(t, http.MethodPost, url+"/events", "Bearer "+demoAdminToken, `{"event_id":"DEMO-AUTH-5"}`)
	checkUnauthorized(t, "POST /events with the admin token", code, h, b)
}

func TestAuthHealthzAndMetricsStayOpen(t *testing.T) {
	url := authAPI(t, demoAdminToken, demoIngestToken)
	if code, _, b := send(t, http.MethodGet, url+"/healthz", "", ""); code != 200 || !strings.Contains(b, `"ok"`) {
		t.Errorf("healthz: %d %s", code, b)
	}
	if code, _, b := send(t, http.MethodGet, url+"/metrics", "", ""); code != 200 || !strings.Contains(b, "relay_queue_pending") {
		t.Errorf("metrics: %d %s", code, b)
	}
}
