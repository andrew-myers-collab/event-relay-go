package sign

import (
	"net/http"
	"testing"
	"time"
)

const (
	secret = "demo-secret-not-real"
	body   = `{"event_id":"DEMO-1"}`
)

func TestSignKnownAnswer(t *testing.T) {
	// Reference value made with an independent HMAC-SHA256 tool.
	want := "sha256=a88e42d15ceaf28e37cfdac9eb5df684e51d863f710e0a78ea8ab1c961395fc6"
	if got := Sign(secret, 1700000000, []byte(body)); got != want {
		t.Errorf("Sign = %s, want %s", got, want)
	}
}

func TestApplyThenVerify(t *testing.T) {
	now := time.Unix(1700000000, 0)
	h := http.Header{}
	Apply(h, secret, []byte(body), now)
	if h.Get(TimestampHeader) != "1700000000" {
		t.Errorf("timestamp header = %q", h.Get(TimestampHeader))
	}
	if err := Verify(secret, h, []byte(body), now.Add(time.Minute), 5*time.Minute); err != nil {
		t.Errorf("valid request rejected: %v", err)
	}
}

func TestVerifyRejects(t *testing.T) {
	now := time.Unix(1700000000, 0)
	signed := func() http.Header {
		h := http.Header{}
		Apply(h, secret, []byte(body), now)
		return h
	}
	cases := []struct {
		name   string
		h      http.Header
		secret string
		body   string
		at     time.Time
		want   error
	}{
		{"wrong secret", signed(), "other", body, now, ErrMismatch},
		{"changed body", signed(), secret, body + " ", now, ErrMismatch},
		{"too old", signed(), secret, body, now.Add(10 * time.Minute), ErrExpired},
		{"from the future", signed(), secret, body, now.Add(-10 * time.Minute), ErrExpired},
		{"no headers", http.Header{}, secret, body, now, ErrBadTimestamp},
		{"no signature", http.Header{TimestampHeader: {"1700000000"}}, secret, body, now, ErrMismatch},
	}
	for _, c := range cases {
		if err := Verify(c.secret, c.h, []byte(c.body), c.at, 5*time.Minute); err != c.want {
			t.Errorf("%s: err = %v, want %v", c.name, err, c.want)
		}
	}
	// A moved timestamp breaks the signature even when the body is intact.
	h := signed()
	h.Set(TimestampHeader, "1700000001")
	if err := Verify(secret, h, []byte(body), now, 0); err != ErrMismatch {
		t.Errorf("moved timestamp: err = %v", err)
	}
}
