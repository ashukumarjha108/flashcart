package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ashukumarjha108/flashcart/internal/inventory"
	"github.com/ashukumarjha108/flashcart/internal/shop"
)

func orderID(t *testing.T, res shop.CheckoutResult) int64 {
	t.Helper()
	var o shop.Order
	if err := json.Unmarshal(res.Body, &o); err != nil {
		t.Fatal(err)
	}
	return o.ID
}

func pay(t *testing.T, e *env, eventID string, order int64, amount int64) string {
	t.Helper()
	outcome, err := e.shop.ApplyPayment(context.Background(), shop.PaymentEvent{
		EventID: eventID, OrderID: order, Status: "captured", AmountPaise: amount,
	})
	if err != nil {
		t.Fatalf("payment %s: %v", eventID, err)
	}
	return outcome
}

func TestPaymentMovesReservedToSold(t *testing.T) {
	e := newEnv(t, inventory.Conditional{}, time.Hour)
	p := e.newProduct(t, 10, 2500)
	id := orderID(t, checkout(t, e.shop, "key-1", "cust-1", shop.Item{ProductID: p.ID, Qty: 2}))

	if got := pay(t, e, "evt-1", id, 5000); got != shop.OutcomePaid {
		t.Fatalf("outcome = %s, want paid", got)
	}
	if got := pay(t, e, "evt-1", id, 5000); got != shop.OutcomeDuplicateEvent {
		t.Fatalf("redelivered event outcome = %s, want duplicate_event", got)
	}
	if got := pay(t, e, "evt-2", id, 5000); got != shop.OutcomeAlreadyPaid {
		t.Fatalf("second capture outcome = %s, want already_paid", got)
	}
	if b := e.buckets(t, p.ID); b.available != 8 || b.reserved != 0 || b.sold != 2 {
		t.Fatalf("buckets = %+v, want available=8 reserved=0 sold=2", b)
	}
	o, err := e.shop.GetOrder(context.Background(), id)
	if err != nil || o.Status != shop.StatusPaid || o.PaidAt == nil {
		t.Fatalf("order = %+v, err = %v", o, err)
	}
	if n := e.count(t, `SELECT count(*) FROM outbox_events WHERE event_type = 'order.paid'`); n != 1 {
		t.Fatalf("order.paid events = %d, want 1", n)
	}
}

func TestPaymentWithWrongAmountChangesNothing(t *testing.T) {
	e := newEnv(t, inventory.Conditional{}, time.Hour)
	p := e.newProduct(t, 10, 2500)
	id := orderID(t, checkout(t, e.shop, "key-1", "cust-1", shop.Item{ProductID: p.ID, Qty: 1}))

	_, err := e.shop.ApplyPayment(context.Background(), shop.PaymentEvent{
		EventID: "evt-1", OrderID: id, Status: "captured", AmountPaise: 1,
	})
	if !errors.Is(err, shop.ErrAmountMismatch) {
		t.Fatalf("err = %v, want ErrAmountMismatch", err)
	}
	if n := e.count(t, `SELECT count(*) FROM payment_events`); n != 0 {
		t.Fatalf("payment_events = %d, want 0 (rolled back)", n)
	}
	if b := e.buckets(t, p.ID); b.reserved != 1 || b.sold != 0 {
		t.Fatalf("buckets = %+v", b)
	}
}

func TestExpiryReleasesStockAndLatePaymentNeedsRefund(t *testing.T) {
	e := newEnv(t, inventory.Conditional{}, time.Millisecond)
	p := e.newProduct(t, 5, 2500)
	id := orderID(t, checkout(t, e.shop, "key-1", "cust-1", shop.Item{ProductID: p.ID, Qty: 3}))
	time.Sleep(20 * time.Millisecond)

	n, err := e.shop.ExpireDue(context.Background(), 100)
	if err != nil || n != 1 {
		t.Fatalf("ExpireDue = %d, %v; want 1", n, err)
	}
	if b := e.buckets(t, p.ID); b.available != 5 || b.reserved != 0 {
		t.Fatalf("buckets = %+v, want all 5 available again", b)
	}
	if got := pay(t, e, "evt-late", id, 7500); got != shop.OutcomeRefundRequired {
		t.Fatalf("late payment outcome = %s, want refund_required", got)
	}
	if b := e.buckets(t, p.ID); b.available != 5 || b.sold != 0 {
		t.Fatalf("late payment changed stock: %+v", b)
	}
	if n := e.count(t, `SELECT count(*) FROM outbox_events WHERE event_type IN ('order.expired', 'order.refund_required')`); n != 2 {
		t.Fatalf("expired+refund events = %d, want 2", n)
	}
}

// Payments and expiry workers racing over the same orders: every order ends
// up exactly paid or expired, and no unit is lost or counted twice.
func TestPaymentsRacingExpiryKeepStockConsistent(t *testing.T) {
	const orders = 120
	e := newEnv(t, inventory.Conditional{}, time.Millisecond)
	p := e.newProduct(t, orders, 1000)
	ids := make([]int64, orders)
	for i := range orders {
		ids[i] = orderID(t, checkout(t, e.shop, fmt.Sprintf("key-%d", i), "cust", shop.Item{ProductID: p.ID, Qty: 1}))
	}
	time.Sleep(10 * time.Millisecond) // every reservation is now past its expiry

	var wg sync.WaitGroup
	errs := make(chan error, orders+4)
	for _, id := range ids {
		wg.Go(func() {
			_, err := e.shop.ApplyPayment(context.Background(), shop.PaymentEvent{
				EventID: fmt.Sprintf("evt-%d", id), OrderID: id, Status: "captured", AmountPaise: 1000,
			})
			if err != nil {
				errs <- err
			}
		})
	}
	for range 4 {
		wg.Go(func() {
			for {
				n, err := e.shop.ExpireDue(context.Background(), 10)
				if err != nil {
					errs <- err
					return
				}
				if n == 0 {
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	// Anything the racing workers skipped (SKIP LOCKED) is expired now.
	if _, err := e.shop.ExpireDue(context.Background(), orders); err != nil {
		t.Fatal(err)
	}

	paid := e.count(t, `SELECT count(*) FROM orders WHERE status = 'paid'`)
	expired := e.count(t, `SELECT count(*) FROM orders WHERE status = 'expired'`)
	b := e.buckets(t, p.ID)
	if paid+expired != orders || b.sold != paid || b.available != expired || b.reserved != 0 {
		t.Fatalf("paid=%d expired=%d buckets=%+v", paid, expired, b)
	}
	refunds := e.count(t, `SELECT count(*) FROM payment_events WHERE outcome = 'refund_required'`)
	if refunds != expired {
		t.Fatalf("refund_required = %d, want one per expired order (%d)", refunds, expired)
	}
	t.Logf("paid=%d expired=%d", paid, expired)
}

// Several expiry workers share a backlog through SKIP LOCKED without
// expiring any order twice.
func TestExpiryWorkersShareBacklog(t *testing.T) {
	const orders = 200
	e := newEnv(t, inventory.Conditional{}, time.Millisecond)
	p := e.newProduct(t, orders, 1000)
	for i := range orders {
		checkout(t, e.shop, fmt.Sprintf("key-%d", i), "cust", shop.Item{ProductID: p.ID, Qty: 1})
	}
	time.Sleep(10 * time.Millisecond)

	var wg sync.WaitGroup
	var mu sync.Mutex
	total := 0
	for range 4 {
		wg.Go(func() {
			for {
				n, err := e.shop.ExpireDue(context.Background(), 25)
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				total += n
				mu.Unlock()
				if n == 0 {
					return
				}
			}
		})
	}
	wg.Wait()
	if total != orders {
		t.Fatalf("expired %d orders in total, want %d", total, orders)
	}
	if b := e.buckets(t, p.ID); b.available != orders || b.reserved != 0 {
		t.Fatalf("buckets = %+v", b)
	}
}
