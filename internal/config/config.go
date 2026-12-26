// Package config reads service settings from environment variables.
package config

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/ashukumarjha108/flashcart/internal/inventory"
)

// Config holds every setting; Load fills it from the environment.
type Config struct {
	HTTPAddr             string        // HTTP_ADDR
	DatabaseURL          string        // DATABASE_URL (required)
	DBMaxConns           int32         // DB_MAX_CONNS
	Strategy             string        // INVENTORY_STRATEGY
	OptimisticMaxRetries int           // OPTIMISTIC_MAX_RETRIES
	ReservationTTL       time.Duration // RESERVATION_TTL
	WebhookSecret        string        // WEBHOOK_SECRET (required)
	WebhookTolerance     time.Duration // WEBHOOK_TOLERANCE
	RequestTimeout       time.Duration // REQUEST_TIMEOUT
	ExpiryInterval       time.Duration // EXPIRY_INTERVAL
	OutboxInterval       time.Duration // OUTBOX_INTERVAL
	IdempotencyRetention time.Duration // IDEMPOTENCY_RETENTION
	LogLevel             string        // LOG_LEVEL: debug, info, warn, error
}

// Load reads the environment through getenv (pass os.Getenv).
func Load(getenv func(string) string) (Config, error) {
	c := Config{
		HTTPAddr:      or(getenv("HTTP_ADDR"), ":8080"),
		DatabaseURL:   getenv("DATABASE_URL"),
		Strategy:      or(getenv("INVENTORY_STRATEGY"), "conditional"),
		WebhookSecret: getenv("WEBHOOK_SECRET"),
		LogLevel:      or(getenv("LOG_LEVEL"), "info"),
	}
	var errs []error
	c.DBMaxConns = int32(intVar(getenv, "DB_MAX_CONNS", 20, &errs))
	c.OptimisticMaxRetries = intVar(getenv, "OPTIMISTIC_MAX_RETRIES", 8, &errs)
	c.ReservationTTL = durVar(getenv, "RESERVATION_TTL", 10*time.Minute, &errs)
	c.WebhookTolerance = durVar(getenv, "WEBHOOK_TOLERANCE", 5*time.Minute, &errs)
	c.RequestTimeout = durVar(getenv, "REQUEST_TIMEOUT", 5*time.Second, &errs)
	c.ExpiryInterval = durVar(getenv, "EXPIRY_INTERVAL", 5*time.Second, &errs)
	c.OutboxInterval = durVar(getenv, "OUTBOX_INTERVAL", time.Second, &errs)
	c.IdempotencyRetention = durVar(getenv, "IDEMPOTENCY_RETENTION", 24*time.Hour, &errs)

	if c.DatabaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL is required"))
	}
	if len(c.WebhookSecret) < 16 {
		errs = append(errs, errors.New("WEBHOOK_SECRET is required (at least 16 characters)"))
	}
	if _, err := inventory.New(c.Strategy, c.OptimisticMaxRetries); err != nil {
		errs = append(errs, err)
	}
	if c.DBMaxConns < 1 {
		errs = append(errs, errors.New("DB_MAX_CONNS must be at least 1"))
	}
	for name, d := range map[string]time.Duration{
		"RESERVATION_TTL": c.ReservationTTL, "WEBHOOK_TOLERANCE": c.WebhookTolerance,
		"REQUEST_TIMEOUT": c.RequestTimeout, "EXPIRY_INTERVAL": c.ExpiryInterval,
		"OUTBOX_INTERVAL": c.OutboxInterval, "IDEMPOTENCY_RETENTION": c.IdempotencyRetention,
	} {
		if d <= 0 {
			errs = append(errs, fmt.Errorf("%s must be positive", name))
		}
	}
	return c, errors.Join(errs...)
}

func or(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

func intVar(getenv func(string) string, key string, def int, errs *[]error) int {
	v := getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s: %w", key, err))
		return def
	}
	return n
}

func durVar(getenv func(string) string, key string, def time.Duration, errs *[]error) time.Duration {
	v := getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s: %w", key, err))
		return def
	}
	return d
}
