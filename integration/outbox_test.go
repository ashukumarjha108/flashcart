package integration

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ashukumarjha108/flashcart/internal/inventory"
	"github.com/ashukumarjha108/flashcart/internal/outbox"
	"github.com/ashukumarjha108/flashcart/internal/shop"
)

// Two relays draining the same table publish every event exactly once when
// nothing fails.
func TestRelaysPublishEachEventOnce(t *testing.T) {
	const orders = 150
	e := newEnv(t, inventory.Conditional{}, time.Hour)
	p := e.newProduct(t, orders, 1000)
	for i := range orders {
		checkout(t, e.shop, fmt.Sprintf("key-%d", i), "cust", shop.Item{ProductID: p.ID, Qty: 1})
	}

	var mu sync.Mutex
	seen := map[int64]int{}
	sink := outbox.FuncSink(func(_ context.Context, ev outbox.Event) error {
		mu.Lock()
		defer mu.Unlock()
		seen[ev.ID]++
		return nil
	})
	var wg sync.WaitGroup
	for range 2 {
		r := &outbox.Relay{Pool: e.pool, Sink: sink, BatchSize: 20}
		wg.Go(func() {
			for {
				n, err := r.RunOnce(context.Background())
				if err != nil {
					t.Error(err)
					return
				}
				if n == 0 {
					return
				}
			}
		})
	}
	wg.Wait()

	if len(seen) != orders {
		t.Fatalf("published %d distinct events, want %d", len(seen), orders)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("event %d published %d times", id, n)
		}
	}
	if n := e.count(t, `SELECT count(*) FROM outbox_events WHERE published_at IS NULL`); n != 0 {
		t.Fatalf("%d events left unpublished", n)
	}
}

// A sink failure leaves the event (and everything after it) for the next
// pass, with the attempt and error recorded.
func TestRelayRetriesAfterSinkFailure(t *testing.T) {
	e := newEnv(t, inventory.Conditional{}, time.Hour)
	p := e.newProduct(t, 3, 1000)
	for i := range 3 {
		checkout(t, e.shop, fmt.Sprintf("key-%d", i), "cust", shop.Item{ProductID: p.ID, Qty: 1})
	}
	failOnce := true
	var published []int64
	r := &outbox.Relay{Pool: e.pool, BatchSize: 10, Sink: outbox.FuncSink(func(_ context.Context, ev outbox.Event) error {
		if failOnce {
			failOnce = false
			return errors.New("broker unavailable")
		}
		published = append(published, ev.ID)
		return nil
	})}

	if n, err := r.RunOnce(context.Background()); err != nil || n != 0 {
		t.Fatalf("first pass = %d, %v; want 0 published", n, err)
	}
	var attempts int
	var lastErr string
	if err := e.pool.QueryRow(context.Background(),
		`SELECT attempts, last_error FROM outbox_events ORDER BY id LIMIT 1`).Scan(&attempts, &lastErr); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 || lastErr != "broker unavailable" {
		t.Fatalf("attempts=%d last_error=%q", attempts, lastErr)
	}
	if n, err := r.RunOnce(context.Background()); err != nil || n != 3 {
		t.Fatalf("second pass = %d, %v; want 3 published", n, err)
	}
	for i := 1; i < len(published); i++ {
		if published[i] <= published[i-1] {
			t.Fatalf("events published out of order: %v", published)
		}
	}
}
