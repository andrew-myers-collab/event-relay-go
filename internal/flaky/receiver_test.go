package flaky

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"eventrelay/internal/sign"
)

func send(t *testing.T, h http.Handler, path, key, body string) int {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code
}

func TestReceiverCountsDuplicatesAndRejects(t *testing.T) {
	f := New(0, 1)
	f.SetRejectSKU("DEMO-BAD-SKU")
	cases := []struct {
		path, key, body string
		want            int
	}{
		{"/wms", "", `{}`, 400},
		{"/wms", "K1", `{"sku":"DEMO-1001"}`, 200},
		{"/wms", "K1", `{"sku":"DEMO-1001"}`, 200},
		{"/billing", "K1", `{"sku":"DEMO-1001"}`, 200},
		{"/wms", "K2", `{"sku":"DEMO-BAD-SKU"}`, 422},
	}
	for i, c := range cases {
		if got := send(t, f, c.path, c.key, c.body); got != c.want {
			t.Errorf("case %d: got %d, want %d", i, got, c.want)
		}
	}
	s := f.Stats()
	if s.Unique != 2 || s.Duplicates != 1 || s.Rejects != 1 || s.Attempts != 5 {
		t.Errorf("stats = %+v", s)
	}
}

func TestReceiverDownAndBack(t *testing.T) {
	f := New(0, 1)
	f.SetDown(true)
	if got := send(t, f, "/wms", "K1", `{}`); got != 503 {
		t.Fatalf("down: got %d, want 503", got)
	}
	f.SetDown(false)
	if got := send(t, f, "/wms", "K1", `{}`); got != 200 {
		t.Fatalf("up: got %d, want 200", got)
	}
	if s := f.Stats(); s.Failures != 1 || s.Unique != 1 {
		t.Errorf("stats = %+v", s)
	}
}

func TestReceiverChecksSignatureOnSignedPathOnly(t *testing.T) {
	f := New(0, 1)
	f.SetSecret("/wms", "demo-secret-not-real")
	body := `{"sku":"DEMO-1001"}`
	post := func(path string, secret string) int {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Idempotency-Key", "K1")
		if secret != "" {
			sign.Apply(req.Header, secret, []byte(body), time.Now())
		}
		rec := httptest.NewRecorder()
		f.ServeHTTP(rec, req)
		return rec.Code
	}
	cases := []struct {
		path, secret string
		want         int
	}{
		{"/wms", "demo-secret-not-real", 200},
		{"/wms", "wrong-secret", 401},
		{"/wms", "", 401},
		{"/billing", "", 200}, // this path is not signed
	}
	for i, c := range cases {
		if got := post(c.path, c.secret); got != c.want {
			t.Errorf("case %d: got %d, want %d", i, got, c.want)
		}
	}
	if s := f.Stats(); s.Verified != 1 || s.BadSignatures != 2 {
		t.Errorf("stats = %+v", s)
	}
}

func TestReceiverFailsAtFullRate(t *testing.T) {
	f := New(1, 1)
	if got := send(t, f, "/wms", "K1", `{}`); got != 503 {
		t.Fatalf("got %d, want 503", got)
	}
}
