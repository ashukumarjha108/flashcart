package shop

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
)

// ExpireDue expires up to limit pending orders whose reservation time has
// passed and returns their units to available stock. It returns how many
// orders it expired.
//
// FOR UPDATE SKIP LOCKED lets several workers run at once without waiting on
// each other, and skips any order a payment is updating right now.
func (s *Service) ExpireDue(ctx context.Context, limit int) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	rows, err := tx.Query(ctx,
		`SELECT id FROM orders
		  WHERE status = 'pending' AND expires_at <= now()
		  ORDER BY expires_at
		  LIMIT $1
		    FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return 0, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, tx.Commit(ctx)
	}

	if _, err := tx.Exec(ctx,
		`UPDATE orders SET status = 'expired', updated_at = now() WHERE id = ANY($1)`, ids); err != nil {
		return 0, err
	}
	// Release per product, summed over all expired orders, in ascending
	// product_id (the global lock order).
	rows, err = tx.Query(ctx,
		`SELECT product_id, sum(qty)::int FROM order_items
		  WHERE order_id = ANY($1)
		  GROUP BY product_id
		  ORDER BY product_id`, ids)
	if err != nil {
		return 0, err
	}
	type release struct {
		ProductID int64
		Qty       int
	}
	releases, err := pgx.CollectRows(rows, pgx.RowToStructByPos[release])
	if err != nil {
		return 0, err
	}
	for _, r := range releases {
		if err := shiftUnits(ctx, tx, r.ProductID, r.Qty, "reserved", "available"); err != nil {
			return 0, err
		}
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload)
		 SELECT 'order', id, 'order.expired', jsonb_build_object('order_id', id)
		   FROM unnest($1::bigint[]) AS id`, ids); err != nil {
		return 0, err
	}
	return len(ids), tx.Commit(ctx)
}

// PurgeIdempotencyKeys deletes stored responses older than retention. After
// that a client may reuse the key for a new request.
func (s *Service) PurgeIdempotencyKeys(ctx context.Context, retention time.Duration) (int64, error) {
	tag, err := s.pool.Exec(ctx,
		`DELETE FROM idempotency_keys WHERE created_at < now() - $1 * interval '1 millisecond'`,
		retention.Milliseconds())
	return tag.RowsAffected(), err
}

// ExpiryWorker periodically expires reservations and purges old keys.
type ExpiryWorker struct {
	Service      *Service
	Interval     time.Duration
	Batch        int
	KeyRetention time.Duration
	Logger       *slog.Logger
}

// Run loops until ctx is cancelled.
func (w *ExpiryWorker) Run(ctx context.Context) {
	batch := w.Batch
	if batch <= 0 {
		batch = 500
	}
	t := time.NewTicker(w.Interval)
	defer t.Stop()
	for {
		for { // drain: keep going while full batches come back
			n, err := w.Service.ExpireDue(ctx, batch)
			if err != nil {
				if ctx.Err() == nil {
					w.Logger.Error("expiry pass failed", "err", err)
				}
				break
			}
			if n > 0 {
				w.Logger.Info("reservations expired", "orders", n)
			}
			if n < batch {
				break
			}
		}
		if w.KeyRetention > 0 {
			if _, err := w.Service.PurgeIdempotencyKeys(ctx, w.KeyRetention); err != nil && ctx.Err() == nil {
				w.Logger.Error("idempotency key purge failed", "err", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
