package shop

import (
	"context"
	"errors"
	"fmt"

	"github.com/ashukumarjha108/flashcart/internal/outbox"
	"github.com/jackc/pgx/v5"
)

// PaymentEvent is a payment-provider notification whose signature has
// already been verified.
type PaymentEvent struct {
	EventID     string `json:"event_id"`
	OrderID     int64  `json:"order_id"`
	Status      string `json:"status"` // "captured" or "failed"
	AmountPaise int64  `json:"amount_paise"`
}

// Outcomes of ApplyPayment.
const (
	OutcomePaid           = "paid"
	OutcomeDuplicateEvent = "duplicate_event" // this event_id was processed before
	OutcomeAlreadyPaid    = "already_paid"    // a second capture for a paid order
	OutcomeRefundRequired = "refund_required" // money arrived after the reservation expired
	OutcomePaymentFailed  = "payment_failed"  // reservation is kept until it expires
)

func (e PaymentEvent) validate() error {
	switch {
	case e.EventID == "" || len(e.EventID) > 128:
		return fmt.Errorf("%w: event_id must be 1-128 characters", ErrInvalid)
	case e.OrderID <= 0:
		return fmt.Errorf("%w: order_id must be positive", ErrInvalid)
	case e.Status != "captured" && e.Status != "failed":
		return fmt.Errorf("%w: status must be captured or failed", ErrInvalid)
	case e.AmountPaise < 0:
		return fmt.Errorf("%w: amount_paise must be >= 0", ErrInvalid)
	}
	return nil
}

// ApplyPayment records a payment event exactly once and moves a pending
// order to paid (its units go from reserved to sold).
//
// The order row is locked first, so a payment and the expiry worker never
// both act on the same order: whichever locks it first wins, and the other
// sees the result. Redelivered events are detected by the payment_events
// primary key and change nothing.
func (s *Service) ApplyPayment(ctx context.Context, ev PaymentEvent) (string, error) {
	if err := ev.validate(); err != nil {
		return "", err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	var status string
	var total int64
	err = tx.QueryRow(ctx,
		`SELECT status, total_paise FROM orders WHERE id = $1 FOR UPDATE`, ev.OrderID,
	).Scan(&status, &total)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", err
	}

	tag, err := tx.Exec(ctx,
		`INSERT INTO payment_events (event_id, order_id, outcome) VALUES ($1, $2, 'processing')
		 ON CONFLICT (event_id) DO NOTHING`, ev.EventID, ev.OrderID)
	if err != nil {
		return "", err
	}
	if tag.RowsAffected() == 0 {
		return OutcomeDuplicateEvent, nil
	}

	var outcome string
	switch {
	case ev.Status == "failed":
		outcome = OutcomePaymentFailed
	case status == StatusPaid:
		outcome = OutcomeAlreadyPaid
		if err := outbox.Add(ctx, tx, "order", ev.OrderID, "payment.duplicate", ev); err != nil {
			return "", err
		}
	case status == StatusExpired:
		outcome = OutcomeRefundRequired
		if err := outbox.Add(ctx, tx, "order", ev.OrderID, "order.refund_required", ev); err != nil {
			return "", err
		}
	default: // pending
		if ev.AmountPaise != total {
			return "", fmt.Errorf("%w: got %d, order total %d", ErrAmountMismatch, ev.AmountPaise, total)
		}
		if _, err := tx.Exec(ctx,
			`UPDATE orders SET status = 'paid', paid_at = now(), updated_at = now() WHERE id = $1`,
			ev.OrderID); err != nil {
			return "", err
		}
		if err := moveStock(ctx, tx, ev.OrderID, "reserved", "sold"); err != nil {
			return "", err
		}
		if err := outbox.Add(ctx, tx, "order", ev.OrderID, "order.paid", ev); err != nil {
			return "", err
		}
		outcome = OutcomePaid
	}

	if _, err := tx.Exec(ctx,
		`UPDATE payment_events SET outcome = $2 WHERE event_id = $1`, ev.EventID, outcome); err != nil {
		return "", err
	}
	return outcome, tx.Commit(ctx)
}

// moveStock moves an order's units between two inventory buckets, one
// product at a time in ascending product_id (the global lock order).
func moveStock(ctx context.Context, tx pgx.Tx, orderID int64, from, to string) error {
	rows, err := tx.Query(ctx,
		`SELECT product_id, qty FROM order_items WHERE order_id = $1 ORDER BY product_id`, orderID)
	if err != nil {
		return err
	}
	lines, err := pgx.CollectRows(rows, pgx.RowToStructByPos[struct {
		ProductID int64
		Qty       int
	}])
	if err != nil {
		return err
	}
	for _, l := range lines {
		if err := shiftUnits(ctx, tx, l.ProductID, l.Qty, from, to); err != nil {
			return err
		}
	}
	return nil
}

// shiftUnits runs one bucket-to-bucket move. from/to are fixed column names
// chosen by this package, never user input.
func shiftUnits(ctx context.Context, tx pgx.Tx, productID int64, qty int, from, to string) error {
	if !validBucket(from) || !validBucket(to) {
		return fmt.Errorf("invalid stock bucket %q -> %q", from, to)
	}
	_, err := tx.Exec(ctx,
		`UPDATE inventory
		    SET `+from+` = `+from+` - $2, `+to+` = `+to+` + $2,
		        version = version + 1, updated_at = now()
		  WHERE product_id = $1`, productID, qty)
	return err
}

func validBucket(b string) bool { return b == "available" || b == "reserved" || b == "sold" }
