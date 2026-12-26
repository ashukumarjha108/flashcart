// Package inventory holds four interchangeable ways to reserve stock inside a
// checkout transaction. Three are safe under concurrency; Naive is kept on
// purpose to demonstrate the lost-update bug the others prevent.
//
// All strategies move units from inventory.available to inventory.reserved.
// They run inside the caller's transaction (PostgreSQL's default READ
// COMMITTED isolation), so the reservation commits or rolls back together
// with the order that needs it.
package inventory

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

var (
	// ErrOutOfStock means fewer units are available than requested.
	ErrOutOfStock = errors.New("out of stock")
	// ErrUnknownProduct means the product has no inventory row.
	ErrUnknownProduct = errors.New("unknown product")
	// ErrConflict means the optimistic strategy ran out of retries because
	// other transactions kept changing the row. The request is safe to retry.
	ErrConflict = errors.New("write conflict, retries exhausted")
)

// Strategy reserves qty units of a product inside tx.
type Strategy interface {
	Name() string
	Reserve(ctx context.Context, tx pgx.Tx, productID int64, qty int) error
}

// Stats are counters a strategy may expose for the load test.
type Stats struct {
	Retries   int64 // optimistic re-reads after a version mismatch
	Conflicts int64 // reservations abandoned after MaxRetries
}

// StatsReporter is implemented by strategies that keep counters.
type StatsReporter interface{ Stats() Stats }

// Names lists the accepted strategy names.
var Names = []string{"naive", "pessimistic", "optimistic", "conditional"}

// New builds a strategy by name. maxRetries only applies to "optimistic".
func New(name string, maxRetries int) (Strategy, error) {
	switch name {
	case "naive":
		return Naive{}, nil
	case "pessimistic":
		return Pessimistic{}, nil
	case "optimistic":
		return &Optimistic{MaxRetries: maxRetries}, nil
	case "conditional":
		return Conditional{}, nil
	default:
		return nil, fmt.Errorf("unknown inventory strategy %q (want one of %v)", name, Names)
	}
}

// Naive reads the stock, checks it in Go and writes back the value it
// computed. Two transactions that read the same value both pass the check and
// the second write overwrites the first (a lost update), so more units are
// sold than exist. Do not use it; it is here to be measured.
type Naive struct {
	// ThinkTime widens the gap between the read and the write. Tests use it
	// to make the race deterministic; the load test leaves it at zero.
	ThinkTime time.Duration
}

func (Naive) Name() string { return "naive" }

func (n Naive) Reserve(ctx context.Context, tx pgx.Tx, productID int64, qty int) error {
	var available, reserved int
	err := tx.QueryRow(ctx,
		`SELECT available, reserved FROM inventory WHERE product_id = $1`, productID,
	).Scan(&available, &reserved)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrUnknownProduct
	}
	if err != nil {
		return err
	}
	if available < qty {
		return ErrOutOfStock
	}
	if n.ThinkTime > 0 {
		if err := sleep(ctx, n.ThinkTime); err != nil {
			return err
		}
	}
	// The bug: absolute values computed from a read that may already be stale.
	_, err = tx.Exec(ctx,
		`UPDATE inventory
		    SET available = $2, reserved = $3, version = version + 1, updated_at = now()
		  WHERE product_id = $1`,
		productID, available-qty, reserved+qty)
	return err
}

// Pessimistic locks the inventory row with SELECT ... FOR UPDATE before
// checking it. Concurrent checkouts of the same product queue on the row lock
// until the holder commits, so every check sees the latest committed stock.
type Pessimistic struct{}

func (Pessimistic) Name() string { return "pessimistic" }

func (Pessimistic) Reserve(ctx context.Context, tx pgx.Tx, productID int64, qty int) error {
	var available int
	err := tx.QueryRow(ctx,
		`SELECT available FROM inventory WHERE product_id = $1 FOR UPDATE`, productID,
	).Scan(&available)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrUnknownProduct
	}
	if err != nil {
		return err
	}
	if available < qty {
		return ErrOutOfStock
	}
	_, err = tx.Exec(ctx,
		`UPDATE inventory
		    SET available = available - $2, reserved = reserved + $2,
		        version = version + 1, updated_at = now()
		  WHERE product_id = $1`,
		productID, qty)
	return err
}

// Optimistic reads the row and its version without locking, then updates
// only if the version is unchanged. A mismatch means another transaction
// won; it re-reads and tries again, up to MaxRetries times with jittered
// backoff. Under READ COMMITTED each re-read sees newly committed data, so
// the retry can happen inside the same transaction.
type Optimistic struct {
	MaxRetries int

	retries   atomic.Int64
	conflicts atomic.Int64
}

func (*Optimistic) Name() string { return "optimistic" }

// Stats returns the retry and conflict counters since creation.
func (o *Optimistic) Stats() Stats {
	return Stats{Retries: o.retries.Load(), Conflicts: o.conflicts.Load()}
}

func (o *Optimistic) Reserve(ctx context.Context, tx pgx.Tx, productID int64, qty int) error {
	for attempt := 0; ; attempt++ {
		var available int
		var version int64
		err := tx.QueryRow(ctx,
			`SELECT available, version FROM inventory WHERE product_id = $1`, productID,
		).Scan(&available, &version)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrUnknownProduct
		}
		if err != nil {
			return err
		}
		if available < qty {
			return ErrOutOfStock
		}
		tag, err := tx.Exec(ctx,
			`UPDATE inventory
			    SET available = available - $3, reserved = reserved + $3,
			        version = version + 1, updated_at = now()
			  WHERE product_id = $1 AND version = $2`,
			productID, version, qty)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 {
			return nil
		}
		if attempt >= o.MaxRetries {
			o.conflicts.Add(1)
			return ErrConflict
		}
		o.retries.Add(1)
		if err := sleep(ctx, backoff(attempt)); err != nil {
			return err
		}
	}
}

// backoff is full-jitter exponential: uniform in [0, min(16ms, 0.5ms*2^n)].
func backoff(attempt int) time.Duration {
	ceiling := 500 * time.Microsecond << min(attempt, 5)
	return rand.N(ceiling + 1)
}

// Conditional does the check and the write in one statement:
// UPDATE ... WHERE available >= qty. PostgreSQL re-evaluates the WHERE clause
// against the latest committed row after waiting for any concurrent writer,
// so the stock can never go below zero and no unit is reserved twice. It is
// one round trip and holds the row lock only from the UPDATE to commit.
type Conditional struct{}

func (Conditional) Name() string { return "conditional" }

func (Conditional) Reserve(ctx context.Context, tx pgx.Tx, productID int64, qty int) error {
	var remaining int
	err := tx.QueryRow(ctx,
		`UPDATE inventory
		    SET available = available - $2, reserved = reserved + $2,
		        version = version + 1, updated_at = now()
		  WHERE product_id = $1 AND available >= $2
		RETURNING available`,
		productID, qty).Scan(&remaining)
	if err == nil {
		return nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	// No row matched: either the product is unknown or stock is too low.
	var exists bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM inventory WHERE product_id = $1)`, productID,
	).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return ErrUnknownProduct
	}
	return ErrOutOfStock
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
