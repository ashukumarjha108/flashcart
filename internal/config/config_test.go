package config

import (
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestLoadDefaults(t *testing.T) {
	c, err := Load(env(map[string]string{
		"DATABASE_URL":   "postgres://localhost/flashcart",
		"WEBHOOK_SECRET": "0123456789abcdef",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.Strategy != "conditional" || c.HTTPAddr != ":8080" || c.ReservationTTL != 10*time.Minute || c.DBMaxConns != 20 {
		t.Fatalf("unexpected defaults: %+v", c)
	}
}

func TestLoadRejectsBadValues(t *testing.T) {
	_, err := Load(env(map[string]string{
		"INVENTORY_STRATEGY": "yolo",
		"RESERVATION_TTL":    "ten minutes",
		"WEBHOOK_SECRET":     "short",
	}))
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, want := range []string{"DATABASE_URL", "WEBHOOK_SECRET", "yolo", "RESERVATION_TTL"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
}
