// Package webhook signs and verifies payment-provider webhooks.
//
// The signature is hex(HMAC-SHA256(secret, timestamp + "." + body)), sent in
// the X-Webhook-Signature header with the Unix timestamp in
// X-Webhook-Timestamp. Razorpay signs the raw body with HMAC-SHA256 the same
// way; including the timestamp (as Stripe does) lets the receiver reject old
// captured requests, and payment_events de-duplicates replays inside the
// allowed window.
package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"time"
)

// Header names.
const (
	HeaderSignature = "X-Webhook-Signature"
	HeaderTimestamp = "X-Webhook-Timestamp"
)

var (
	// ErrBadSignature means the signature is missing or does not match.
	ErrBadSignature = errors.New("webhook signature mismatch")
	// ErrStale means the timestamp is missing, malformed or outside the
	// allowed clock skew.
	ErrStale = errors.New("webhook timestamp outside tolerance")
)

// Sign returns the hex signature for a timestamp and raw body.
func Sign(secret []byte, timestamp string, body []byte) string {
	m := hmac.New(sha256.New, secret)
	m.Write([]byte(timestamp))
	m.Write([]byte{'.'})
	m.Write(body)
	return hex.EncodeToString(m.Sum(nil))
}

// Verify checks the timestamp window first, then the signature, comparing in
// constant time so the check does not leak how many bytes matched.
func Verify(secret []byte, timestamp string, body []byte, signature string, now time.Time, tolerance time.Duration) error {
	ts, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return ErrStale
	}
	skew := now.Sub(time.Unix(ts, 0))
	if skew > tolerance || skew < -tolerance {
		return ErrStale
	}
	got, err := hex.DecodeString(signature)
	if err != nil {
		return ErrBadSignature
	}
	want, _ := hex.DecodeString(Sign(secret, timestamp, body))
	if !hmac.Equal(got, want) {
		return ErrBadSignature
	}
	return nil
}
