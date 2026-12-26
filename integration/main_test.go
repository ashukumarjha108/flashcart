// Package integration runs the service against a real PostgreSQL: an
// embedded one locally, or the server in FLASHCART_TEST_DATABASE_URL (CI).
// Every test gets its own freshly migrated database.
package integration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ashukumarjha108/flashcart/internal/inventory"
	"github.com/ashukumarjha108/flashcart/internal/pgtest"
	"github.com/ashukumarjha108/flashcart/internal/shop"
	"github.com/ashukumarjha108/flashcart/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

var pg *pgtest.Server

func TestMain(m *testing.M) {
	var err error
	pg, err = pgtest.Start(io.Discard)
	if err != nil {
		fmt.Fprintln(os.Stderr, "integration: cannot start PostgreSQL:", err)
		os.Exit(1)
	}
	code := m.Run()
	if err := pg.Stop(); err != nil {
		fmt.Fprintln(os.Stderr, "integration: stop PostgreSQL:", err)
	}
	os.Exit(code)
}

type env struct {
	pool *pgxpool.Pool
	shop *shop.Service
}

func newEnv(t *testing.T, strategy inventory.Strategy, ttl time.Duration) *env {
	t.Helper()
	ctx := context.Background()
	url, drop, err := pg.NewDatabase(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := store.Connect(ctx, url, 20) // CI postgres defaults to max_connections=100
	if err != nil {
		drop()
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.Close(); drop() })
	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	return &env{pool: pool, shop: shop.NewService(pool, strategy, ttl)}
}

func (e *env) newProduct(t *testing.T, stock int, price int64) shop.Product {
	t.Helper()
	p, err := e.shop.CreateProduct(context.Background(), shop.NewProduct{
		SKU: "SKU-" + randHex(4), Name: "Limited sneaker", PricePaise: price, Stock: stock,
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

type buckets struct{ available, reserved, sold int }

func (e *env) buckets(t *testing.T, productID int64) buckets {
	t.Helper()
	var b buckets
	if err := e.pool.QueryRow(context.Background(),
		`SELECT available, reserved, sold FROM inventory WHERE product_id = $1`, productID,
	).Scan(&b.available, &b.reserved, &b.sold); err != nil {
		t.Fatal(err)
	}
	return b
}

// unitsOrdered counts units in all orders for a product (any status).
func (e *env) unitsOrdered(t *testing.T, productID int64) int {
	t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(),
		`SELECT coalesce(sum(qty), 0) FROM order_items WHERE product_id = $1`, productID,
	).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (e *env) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

type tally struct {
	ok, outOfStock, conflict, other int
	firstOther                      error
}

// buyConcurrently starts n one-unit checkouts that are released at the same
// moment and tallies the outcomes.
func buyConcurrently(t *testing.T, svc *shop.Service, productID int64, n int) tally {
	t.Helper()
	var (
		mu    sync.Mutex
		res   tally
		start = make(chan struct{})
		wg    sync.WaitGroup
	)
	for i := range n {
		wg.Go(func() {
			<-start
			_, err := svc.Checkout(context.Background(), fmt.Sprintf("buyer-%d-%s", i, randHex(3)),
				shop.CheckoutRequest{CustomerID: fmt.Sprintf("cust-%d", i), Items: []shop.Item{{ProductID: productID, Qty: 1}}})
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				res.ok++
			case errors.Is(err, shop.ErrOutOfStock):
				res.outOfStock++
			case errors.Is(err, shop.ErrConflict):
				res.conflict++
			default:
				res.other++
				if res.firstOther == nil {
					res.firstOther = err
				}
			}
		})
	}
	close(start)
	wg.Wait()
	return res
}

func checkout(t *testing.T, svc *shop.Service, key, customer string, items ...shop.Item) shop.CheckoutResult {
	t.Helper()
	res, err := svc.Checkout(context.Background(), key, shop.CheckoutRequest{CustomerID: customer, Items: items})
	if err != nil {
		t.Fatalf("checkout %s: %v", key, err)
	}
	return res
}

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
