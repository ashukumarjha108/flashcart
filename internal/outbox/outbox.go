// Package outbox implements the transactional outbox pattern.
//
// Code that changes state calls Add with the same transaction, so the event
// exists if and only if the change committed. A Relay later reads unpublished
// events with FOR UPDATE SKIP LOCKED (several relays can run side by side
// without handing out the same event twice), publishes them to a Sink and
// marks them published. If the process dies between publishing and marking,
// the event is published again on the next pass: delivery is at least once,
// so consumers should de-duplicate by event ID.
package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Event is one row of outbox_events.
type Event struct {
	ID            int64           `json:"id"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   int64           `json:"aggregate_id"`
	Type          string          `json:"type"`
	Payload       json.RawMessage `json:"payload"`
	CreatedAt     time.Time       `json:"created_at"`
}

// Add records an event inside the caller's transaction.
func Add(ctx context.Context, tx pgx.Tx, aggregateType string, aggregateID int64, eventType string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("outbox: marshal %s payload: %w", eventType, err)
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload)
		 VALUES ($1, $2, $3, $4)`,
		aggregateType, aggregateID, eventType, body)
	return err
}

// Sink receives published events (a message broker in production).
type Sink interface {
	Publish(ctx context.Context, e Event) error
}

// LogSink writes events to a structured logger.
type LogSink struct{ Logger *slog.Logger }

func (s LogSink) Publish(_ context.Context, e Event) error {
	s.Logger.Info("outbox event published",
		"event_id", e.ID, "type", e.Type, "aggregate", e.AggregateType, "aggregate_id", e.AggregateID)
	return nil
}

// FuncSink adapts a function to the Sink interface.
type FuncSink func(ctx context.Context, e Event) error

func (f FuncSink) Publish(ctx context.Context, e Event) error { return f(ctx, e) }

// Relay moves events from the table to a Sink.
type Relay struct {
	Pool      *pgxpool.Pool
	Sink      Sink
	BatchSize int
	Interval  time.Duration
	Logger    *slog.Logger
}

// RunOnce publishes up to BatchSize pending events in ID order and returns
// how many were published. It stops at the first event the sink rejects so
// that later events are not published ahead of it; that event's attempt
// count and error are recorded and it is retried on the next pass.
func (r *Relay) RunOnce(ctx context.Context) (int, error) {
	batch := r.batchSize()
	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	rows, err := tx.Query(ctx,
		`SELECT id, aggregate_type, aggregate_id, event_type, payload, created_at
		   FROM outbox_events
		  WHERE published_at IS NULL
		  ORDER BY id
		  LIMIT $1
		    FOR UPDATE SKIP LOCKED`, batch)
	if err != nil {
		return 0, err
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Event, error) {
		var e Event
		err := row.Scan(&e.ID, &e.AggregateType, &e.AggregateID, &e.Type, &e.Payload, &e.CreatedAt)
		return e, err
	})
	if err != nil {
		return 0, err
	}

	published := make([]int64, 0, len(events))
	for _, e := range events {
		if err := r.Sink.Publish(ctx, e); err != nil {
			if _, uerr := tx.Exec(ctx,
				`UPDATE outbox_events SET attempts = attempts + 1, last_error = $2 WHERE id = $1`,
				e.ID, err.Error()); uerr != nil {
				return 0, uerr
			}
			break
		}
		published = append(published, e.ID)
	}
	if len(published) > 0 {
		if _, err := tx.Exec(ctx,
			`UPDATE outbox_events
			    SET published_at = now(), attempts = attempts + 1, last_error = NULL
			  WHERE id = ANY($1)`, published); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(published), nil
}

func (r *Relay) batchSize() int {
	if r.BatchSize <= 0 {
		return 100
	}
	return r.BatchSize
}

// Run calls RunOnce every Interval until ctx is cancelled. When a pass fills
// a whole batch it goes again immediately instead of waiting.
func (r *Relay) Run(ctx context.Context) {
	interval := r.Interval
	if interval <= 0 {
		interval = time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		n, err := r.RunOnce(ctx)
		if err != nil && ctx.Err() == nil && r.Logger != nil {
			r.Logger.Error("outbox relay pass failed", "err", err)
		}
		if err == nil && n >= r.batchSize() {
			continue // a full batch: there may be more waiting
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
