package integration

import (
	"testing"
	"time"

	"github.com/ashukumarjha108/flashcart/internal/inventory"
)

// The three safe strategies must sell exactly the stock, no more, when many
// buyers race for it.
func TestSafeStrategiesNeverOversell(t *testing.T) {
	const stock, buyers = 25, 200
	for _, strategy := range []inventory.Strategy{
		inventory.Pessimistic{},
		&inventory.Optimistic{MaxRetries: 1000},
		inventory.Conditional{},
	} {
		t.Run(strategy.Name(), func(t *testing.T) {
			t.Parallel()
			e := newEnv(t, strategy, time.Hour)
			p := e.newProduct(t, stock, 4999)

			got := buyConcurrently(t, e.shop, p.ID, buyers)

			if got.other != 0 {
				t.Fatalf("unexpected errors: %d (first: %v)", got.other, got.firstOther)
			}
			if got.ok != stock || got.outOfStock != buyers-stock {
				t.Fatalf("ok=%d outOfStock=%d conflict=%d, want ok=%d outOfStock=%d",
					got.ok, got.outOfStock, got.conflict, stock, buyers-stock)
			}
			if ordered := e.unitsOrdered(t, p.ID); ordered != stock {
				t.Fatalf("units ordered = %d, want %d", ordered, stock)
			}
			b := e.buckets(t, p.ID)
			if b.available != 0 || b.reserved != stock || b.available+b.reserved+b.sold != stock {
				t.Fatalf("buckets = %+v, want available=0 reserved=%d", b, stock)
			}
		})
	}
}

// With no retries allowed, optimistic checkouts give up under contention,
// but stock is still never oversold and every outcome is accounted for.
func TestOptimisticWithoutRetriesStaysCorrect(t *testing.T) {
	const stock, buyers = 25, 200
	e := newEnv(t, &inventory.Optimistic{MaxRetries: 0}, time.Hour)
	p := e.newProduct(t, stock, 4999)

	got := buyConcurrently(t, e.shop, p.ID, buyers)

	if got.other != 0 {
		t.Fatalf("unexpected errors: %d (first: %v)", got.other, got.firstOther)
	}
	if got.ok+got.outOfStock+got.conflict != buyers {
		t.Fatalf("outcomes do not add up: %+v", got)
	}
	ordered := e.unitsOrdered(t, p.ID)
	b := e.buckets(t, p.ID)
	if ordered != got.ok || ordered > stock || b.reserved != ordered || b.available != stock-ordered {
		t.Fatalf("ordered=%d ok=%d buckets=%+v", ordered, got.ok, b)
	}
	t.Logf("ok=%d out_of_stock=%d gave_up=%d", got.ok, got.outOfStock, got.conflict)
}

// The naive read-then-write strategy loses updates: more units are ordered
// than existed. ThinkTime widens the race window so the test is not flaky.
func TestNaiveStrategyOversells(t *testing.T) {
	const stock, buyers = 10, 60
	e := newEnv(t, inventory.Naive{ThinkTime: 20 * time.Millisecond}, time.Hour)
	p := e.newProduct(t, stock, 4999)

	got := buyConcurrently(t, e.shop, p.ID, buyers)

	if got.other != 0 {
		t.Fatalf("unexpected errors: %d (first: %v)", got.other, got.firstOther)
	}
	ordered := e.unitsOrdered(t, p.ID)
	if ordered <= stock {
		t.Fatalf("expected the naive strategy to oversell, but only %d of %d units were ordered", ordered, stock)
	}
	t.Logf("naive strategy: %d units ordered from a stock of %d (%d oversold)", ordered, stock, ordered-stock)
}
