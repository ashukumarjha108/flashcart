package webhook

import (
	"errors"
	"strconv"
	"testing"
	"time"
)

func TestVerify(t *testing.T) {
	secret := []byte("whsec_test")
	body := []byte(`{"event_id":"evt_1","order_id":7,"status":"captured","amount_paise":4999}`)
	now := time.Unix(1_800_000_000, 0)
	ts := strconv.FormatInt(now.Unix(), 10)
	good := Sign(secret, ts, body)

	cases := []struct {
		name    string
		secret  []byte
		ts      string
		body    []byte
		sig     string
		wantErr error
	}{
		{"valid", secret, ts, body, good, nil},
		{"tampered body", secret, ts, []byte(`{"event_id":"evt_1","order_id":7,"status":"captured","amount_paise":1}`), good, ErrBadSignature},
		{"wrong secret", []byte("other"), ts, body, good, ErrBadSignature},
		{"signature not hex", secret, ts, body, "zz", ErrBadSignature},
		{"empty signature", secret, ts, body, "", ErrBadSignature},
		{"timestamp too old", secret, strconv.FormatInt(now.Add(-6*time.Minute).Unix(), 10), body, Sign(secret, strconv.FormatInt(now.Add(-6*time.Minute).Unix(), 10), body), ErrStale},
		{"timestamp in future", secret, strconv.FormatInt(now.Add(6*time.Minute).Unix(), 10), body, Sign(secret, strconv.FormatInt(now.Add(6*time.Minute).Unix(), 10), body), ErrStale},
		{"timestamp not a number", secret, "yesterday", body, good, ErrStale},
		{"timestamp changed after signing", secret, strconv.FormatInt(now.Unix()-1, 10), body, good, ErrBadSignature},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := Verify(tc.secret, tc.ts, tc.body, tc.sig, now, 5*time.Minute)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Verify() = %v, want %v", err, tc.wantErr)
			}
		})
	}
}
