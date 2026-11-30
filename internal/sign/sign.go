// Package sign creates and checks HMAC-SHA256 request signatures.
//
// The signed text is the decimal Unix timestamp, a dot, and the raw body.
// The timestamp travels in its own header, so a receiver can reject old
// requests and stop replays.
package sign

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"
	"time"
)

// Header names used on signed requests.
const (
	TimestampHeader = "X-Relay-Timestamp"
	SignatureHeader = "X-Relay-Signature"
)

const prefix = "sha256="

// Errors returned by Verify.
var (
	ErrBadTimestamp = errors.New("timestamp header is missing or not a number")
	ErrExpired      = errors.New("timestamp is outside the allowed window")
	ErrMismatch     = errors.New("signature does not match")
)

// Sign returns the signature header value for a body sent at Unix time ts.
func Sign(secret string, ts int64, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strconv.FormatInt(ts, 10)))
	mac.Write([]byte("."))
	mac.Write(body)
	return prefix + hex.EncodeToString(mac.Sum(nil))
}

// Apply sets both headers for a body sent at the given time.
func Apply(h http.Header, secret string, body []byte, now time.Time) {
	ts := now.Unix()
	h.Set(TimestampHeader, strconv.FormatInt(ts, 10))
	h.Set(SignatureHeader, Sign(secret, ts, body))
}

// Verify checks a request. A tolerance of zero skips the age check.
func Verify(secret string, h http.Header, body []byte, now time.Time, tolerance time.Duration) error {
	ts, err := strconv.ParseInt(h.Get(TimestampHeader), 10, 64)
	if err != nil {
		return ErrBadTimestamp
	}
	if tolerance > 0 {
		age := now.Sub(time.Unix(ts, 0))
		if age < 0 {
			age = -age
		}
		if age > tolerance {
			return ErrExpired
		}
	}
	want := Sign(secret, ts, body)
	if !hmac.Equal([]byte(h.Get(SignatureHeader)), []byte(want)) {
		return ErrMismatch
	}
	return nil
}
