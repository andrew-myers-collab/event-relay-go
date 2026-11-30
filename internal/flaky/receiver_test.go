package flaky

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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

func TestReceiverFailsAtFullRate(t *testing.T) {
	f := New(1, 1)
	if got := send(t, f, "/wms", "K1", `{}`); got != 503 {
		t.Fatalf("got %d, want 503", got)
	}
}
