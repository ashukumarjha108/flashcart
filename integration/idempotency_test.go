package integration

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ashukumarjha108/flashcart/internal/inventory"
	"github.com/ashukumarjha108/flashcart/internal/shop"
)

func TestRepeatedKeyReturnsStoredResponse(t *testing.T) {
	e := newEnv(t, inventory.Conditional{}, time.Hour)
	p := e.newProduct(t, 10, 2500)
	item := shop.Item{ProductID: p.ID, Qty: 2}

	first := checkout(t, e.shop, "key-1", "cust-1", item)
	second := checkout(t, e.shop, "key-1", "cust-1", item)

	if first.Replayed || !second.Replayed {
		t.Fatalf("replayed flags: first=%v second=%v", first.Replayed, second.Replayed)
	}
	if !bytes.Equal(first.Body, second.Body) || second.StatusCode != first.StatusCode {
		t.Fatalf("replayed response differs:\n%s\n%s", first.Body, second.Body)
	}
	if n := e.count(t, `SELECT count(*) FROM orders`); n != 1 {
		t.Fatalf("orders = %d, want 1", n)
	}
	if b := e.buckets(t, p.ID); b.available != 8 || b.reserved != 2 {
		t.Fatalf("buckets = %+v, want available=8 reserved=2", b)
	}
}

// Many identical requests arriving at once must create one order; all of
// them get the same response.
func TestConcurrentDuplicatesCreateOneOrder(t *testing.T) {
	e := newEnv(t, inventory.Pessimistic{}, time.Hour)
	p := e.newProduct(t, 100, 2500)
	req := shop.CheckoutRequest{CustomerID: "cust-1", Items: []shop.Item{{ProductID: p.ID, Qty: 1}}}

	const n = 30
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		bodies  [][]byte
		fresh   int
		start   = make(chan struct{})
		failure error
	)
	for range n {
		wg.Go(func() {
			<-start
			res, err := e.shop.Checkout(context.Background(), "dup-key", req)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failure = err
				return
			}
			bodies = append(bodies, res.Body)
			if !res.Replayed {
				fresh++
			}
		})
	}
	close(start)
	wg.Wait()

	if failure != nil {
		t.Fatal(failure)
	}
	if fresh != 1 {
		t.Fatalf("%d requests created an order, want exactly 1", fresh)
	}
	for _, b := range bodies {
		if !bytes.Equal(b, bodies[0]) {
			t.Fatalf("responses differ:\n%s\n%s", b, bodies[0])
		}
	}
	if got := e.count(t, `SELECT count(*) FROM orders`); got != 1 {
		t.Fatalf("orders = %d, want 1", got)
	}
	if b := e.buckets(t, p.ID); b.available != 99 || b.reserved != 1 {
		t.Fatalf("buckets = %+v", b)
	}
}

func TestKeyReusedWithDifferentBodyIsRejected(t *testing.T) {
	e := newEnv(t, inventory.Conditional{}, time.Hour)
	p := e.newProduct(t, 10, 2500)
	checkout(t, e.shop, "key-1", "cust-1", shop.Item{ProductID: p.ID, Qty: 1})

	_, err := e.shop.Checkout(context.Background(), "key-1",
		shop.CheckoutRequest{CustomerID: "cust-1", Items: []shop.Item{{ProductID: p.ID, Qty: 3}}})
	if !errors.Is(err, shop.ErrKeyReused) {
		t.Fatalf("err = %v, want ErrKeyReused", err)
	}
}

// A rejected attempt does not consume the key: the client can retry with
// the same key once stock is back.
func TestFailedCheckoutDoesNotConsumeKey(t *testing.T) {
	e := newEnv(t, inventory.Conditional{}, time.Hour)
	p := e.newProduct(t, 0, 2500)
	req := shop.CheckoutRequest{CustomerID: "cust-1", Items: []shop.Item{{ProductID: p.ID, Qty: 1}}}

	if _, err := e.shop.Checkout(context.Background(), "key-1", req); !errors.Is(err, shop.ErrOutOfStock) {
		t.Fatalf("err = %v, want ErrOutOfStock", err)
	}
	if _, err := e.pool.Exec(context.Background(),
		`UPDATE inventory SET available = 5 WHERE product_id = $1`, p.ID); err != nil {
		t.Fatal(err)
	}
	if res := checkout(t, e.shop, "key-1", "cust-1", req.Items...); res.Replayed {
		t.Fatal("retry after a failed attempt was treated as a replay")
	}
}

func TestMultiItemCheckoutIsAllOrNothing(t *testing.T) {
	e := newEnv(t, inventory.Conditional{}, time.Hour)
	plenty := e.newProduct(t, 10, 1000)
	scarce := e.newProduct(t, 1, 5000)

	_, err := e.shop.Checkout(context.Background(), "key-1", shop.CheckoutRequest{
		CustomerID: "cust-1",
		Items:      []shop.Item{{ProductID: plenty.ID, Qty: 3}, {ProductID: scarce.ID, Qty: 2}},
	})
	if !errors.Is(err, shop.ErrOutOfStock) {
		t.Fatalf("err = %v, want ErrOutOfStock", err)
	}
	if b := e.buckets(t, plenty.ID); b.available != 10 || b.reserved != 0 {
		t.Fatalf("first product changed although the order failed: %+v", b)
	}
}
