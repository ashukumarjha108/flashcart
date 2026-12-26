package shop

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/ashukumarjha108/flashcart/internal/outbox"
	"github.com/jackc/pgx/v5"
)

// Limits on a single checkout request.
const (
	MaxItems   = 20
	MaxQtyLine = 100
)

// Item is one product line in a checkout request.
type Item struct {
	ProductID int64 `json:"product_id"`
	Qty       int   `json:"qty"`
}

// CheckoutRequest is the body of POST /v1/checkout.
type CheckoutRequest struct {
	CustomerID string `json:"customer_id"`
	Items      []Item `json:"items"`
}

// Line is one product line of a stored order.
type Line struct {
	ProductID      int64 `json:"product_id"`
	Qty            int   `json:"qty"`
	UnitPricePaise int64 `json:"unit_price_paise"`
}

// Order is an order with its lines.
type Order struct {
	ID         int64      `json:"order_id"`
	CustomerID string     `json:"customer_id"`
	Status     string     `json:"status"`
	TotalPaise int64      `json:"total_paise"`
	ExpiresAt  time.Time  `json:"expires_at"`
	PaidAt     *time.Time `json:"paid_at,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
	Items      []Line     `json:"items"`
}

// CheckoutResult is the HTTP status and JSON body to send back. Replayed is
// true when the result was stored by an earlier request with the same key.
type CheckoutResult struct {
	StatusCode int
	Body       json.RawMessage
	Replayed   bool
}

// ValidateKey checks an Idempotency-Key header value.
func ValidateKey(key string) error {
	if key == "" || len(key) > 255 {
		return fmt.Errorf("%w: Idempotency-Key header must be 1-255 characters", ErrInvalid)
	}
	for _, r := range key {
		if r < 0x21 || r > 0x7e {
			return fmt.Errorf("%w: Idempotency-Key must be printable ASCII without spaces", ErrInvalid)
		}
	}
	return nil
}

// normalize validates the request, merges repeated products and sorts lines
// by product_id (the global lock order).
func normalize(req CheckoutRequest) ([]Item, error) {
	if id := strings.TrimSpace(req.CustomerID); id == "" || len(id) > 128 {
		return nil, fmt.Errorf("%w: customer_id must be 1-128 characters", ErrInvalid)
	}
	if len(req.Items) == 0 || len(req.Items) > MaxItems {
		return nil, fmt.Errorf("%w: items must have 1-%d entries", ErrInvalid, MaxItems)
	}
	merged := map[int64]int{}
	for _, it := range req.Items {
		if it.ProductID <= 0 {
			return nil, fmt.Errorf("%w: product_id must be positive", ErrInvalid)
		}
		if it.Qty <= 0 || it.Qty > MaxQtyLine {
			return nil, fmt.Errorf("%w: qty must be 1-%d", ErrInvalid, MaxQtyLine)
		}
		merged[it.ProductID] += it.Qty
		if merged[it.ProductID] > MaxQtyLine {
			return nil, fmt.Errorf("%w: at most %d units of one product", ErrInvalid, MaxQtyLine)
		}
	}
	items := make([]Item, 0, len(merged))
	for id, qty := range merged {
		items = append(items, Item{ProductID: id, Qty: qty})
	}
	slices.SortFunc(items, func(a, b Item) int { return cmp.Compare(a.ProductID, b.ProductID) })
	return items, nil
}

// requestHash fingerprints the normalized request so a reused key with a
// different body can be detected.
func requestHash(customerID string, items []Item) string {
	b, _ := json.Marshal(struct {
		C string `json:"c"`
		I []Item `json:"i"`
	}{customerID, items})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// Checkout reserves stock and creates a pending order in one transaction.
//
// The Idempotency-Key row is inserted first. If another transaction is
// working on the same key, PostgreSQL makes this INSERT wait on the primary
// key until that transaction finishes; if it committed, ON CONFLICT DO NOTHING
// inserts nothing and the stored response is returned instead of creating a
// second order. Failed attempts (for example out of stock) roll back the key
// too, so the client may retry with the same key.
func (s *Service) Checkout(ctx context.Context, key string, req CheckoutRequest) (CheckoutResult, error) {
	if err := ValidateKey(key); err != nil {
		return CheckoutResult{}, err
	}
	items, err := normalize(req)
	if err != nil {
		return CheckoutResult{}, err
	}
	hash := requestHash(req.CustomerID, items)

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return CheckoutResult{}, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	tag, err := tx.Exec(ctx,
		`INSERT INTO idempotency_keys (key, request_hash) VALUES ($1, $2)
		 ON CONFLICT (key) DO NOTHING`, key, hash)
	if err != nil {
		return CheckoutResult{}, err
	}
	if tag.RowsAffected() == 0 {
		return replay(ctx, tx, key, hash)
	}

	prices, err := loadPrices(ctx, tx, items)
	if err != nil {
		return CheckoutResult{}, err
	}
	for _, it := range items { // ascending product_id
		if err := s.strategy.Reserve(ctx, tx, it.ProductID, it.Qty); err != nil {
			return CheckoutResult{}, err
		}
	}

	o := Order{CustomerID: req.CustomerID, Status: StatusPending}
	ids := make([]int64, len(items))
	qtys := make([]int32, len(items))
	unit := make([]int64, len(items))
	for i, it := range items {
		ids[i], qtys[i], unit[i] = it.ProductID, int32(it.Qty), prices[it.ProductID]
		o.TotalPaise += prices[it.ProductID] * int64(it.Qty)
		o.Items = append(o.Items, Line{ProductID: it.ProductID, Qty: it.Qty, UnitPricePaise: prices[it.ProductID]})
	}
	err = tx.QueryRow(ctx,
		`INSERT INTO orders (customer_id, status, total_paise, idempotency_key, expires_at)
		 VALUES ($1, 'pending', $2, $3, now() + $4 * interval '1 millisecond')
		 RETURNING id, expires_at, created_at`,
		o.CustomerID, o.TotalPaise, key, s.ttl.Milliseconds(),
	).Scan(&o.ID, &o.ExpiresAt, &o.CreatedAt)
	if err != nil {
		return CheckoutResult{}, err
	}
	o.ExpiresAt, o.CreatedAt = o.ExpiresAt.UTC(), o.CreatedAt.UTC()
	if _, err := tx.Exec(ctx,
		`INSERT INTO order_items (order_id, product_id, qty, unit_price_paise)
		 SELECT $1, t.product_id, t.qty, t.unit_price
		   FROM unnest($2::bigint[], $3::int[], $4::bigint[]) AS t(product_id, qty, unit_price)`,
		o.ID, ids, qtys, unit); err != nil {
		return CheckoutResult{}, err
	}
	if err := outbox.Add(ctx, tx, "order", o.ID, "order.created", o); err != nil {
		return CheckoutResult{}, err
	}
	body, err := json.Marshal(o)
	if err != nil {
		return CheckoutResult{}, err
	}
	if _, err := tx.Exec(ctx,
		`UPDATE idempotency_keys SET response_code = $2, response_body = $3 WHERE key = $1`,
		key, http.StatusCreated, string(body)); err != nil {
		return CheckoutResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return CheckoutResult{}, err
	}
	return CheckoutResult{StatusCode: http.StatusCreated, Body: body}, nil
}

func replay(ctx context.Context, tx pgx.Tx, key, hash string) (CheckoutResult, error) {
	var storedHash string
	var code *int32
	var body *string
	err := tx.QueryRow(ctx,
		`SELECT request_hash, response_code, response_body FROM idempotency_keys WHERE key = $1`, key,
	).Scan(&storedHash, &code, &body)
	if err != nil {
		return CheckoutResult{}, fmt.Errorf("load stored idempotent response: %w", err)
	}
	if storedHash != hash {
		return CheckoutResult{}, ErrKeyReused
	}
	if code == nil || body == nil {
		// Cannot happen: the response is written in the same transaction
		// that inserts the key, so nobody sees the row without it.
		return CheckoutResult{}, errors.New("idempotency key has no stored response")
	}
	return CheckoutResult{StatusCode: int(*code), Body: json.RawMessage(*body), Replayed: true}, nil
}

func loadPrices(ctx context.Context, tx pgx.Tx, items []Item) (map[int64]int64, error) {
	ids := make([]int64, len(items))
	for i, it := range items {
		ids[i] = it.ProductID
	}
	rows, err := tx.Query(ctx, `SELECT id, price_paise FROM products WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	prices := make(map[int64]int64, len(items))
	var id, price int64
	if _, err := pgx.ForEachRow(rows, []any{&id, &price}, func() error {
		prices[id] = price
		return nil
	}); err != nil {
		return nil, err
	}
	for _, it := range items {
		if _, ok := prices[it.ProductID]; !ok {
			return nil, fmt.Errorf("%w: product %d", ErrUnknownProduct, it.ProductID)
		}
	}
	return prices, nil
}

// GetOrder returns an order with its lines.
func (s *Service) GetOrder(ctx context.Context, id int64) (Order, error) {
	var o Order
	err := s.pool.QueryRow(ctx,
		`SELECT id, customer_id, status, total_paise, expires_at, paid_at, created_at
		   FROM orders WHERE id = $1`, id,
	).Scan(&o.ID, &o.CustomerID, &o.Status, &o.TotalPaise, &o.ExpiresAt, &o.PaidAt, &o.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Order{}, ErrNotFound
	}
	if err != nil {
		return Order{}, err
	}
	o.ExpiresAt, o.CreatedAt = o.ExpiresAt.UTC(), o.CreatedAt.UTC()
	if o.PaidAt != nil {
		t := o.PaidAt.UTC()
		o.PaidAt = &t
	}
	rows, err := s.pool.Query(ctx,
		`SELECT product_id, qty, unit_price_paise FROM order_items WHERE order_id = $1 ORDER BY product_id`, id)
	if err != nil {
		return Order{}, err
	}
	o.Items, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (Line, error) {
		var l Line
		err := row.Scan(&l.ProductID, &l.Qty, &l.UnitPricePaise)
		return l, err
	})
	return o, err
}
