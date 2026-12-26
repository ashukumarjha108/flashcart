// Package shop owns products, orders and every change to stock: checkout
// (available -> reserved), payment (reserved -> sold) and reservation expiry
// (reserved -> available).
//
// Lock order is the same everywhere: an order row (if any) first, then
// inventory rows in ascending product_id. Because no transaction ever waits
// for a lock that sorts before one it already holds, these transactions cannot
// deadlock with each other.
package shop

import (
	"errors"
	"time"

	"github.com/ashukumarjha108/flashcart/internal/inventory"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Order statuses.
const (
	StatusPending = "pending"
	StatusPaid    = "paid"
	StatusExpired = "expired"
)

var (
	// ErrInvalid wraps request validation failures.
	ErrInvalid = errors.New("invalid request")
	// ErrNotFound means the product or order does not exist.
	ErrNotFound = errors.New("not found")
	// ErrDuplicateSKU means a product with that SKU already exists.
	ErrDuplicateSKU = errors.New("sku already exists")
	// ErrKeyReused means an Idempotency-Key came back with a different body.
	ErrKeyReused = errors.New("idempotency key reused with a different request")
	// ErrAmountMismatch means a payment does not match the order total.
	ErrAmountMismatch = errors.New("payment amount does not match order total")
)

// Re-exported so callers only need this package for error checks.
var (
	ErrOutOfStock     = inventory.ErrOutOfStock
	ErrUnknownProduct = inventory.ErrUnknownProduct
	ErrConflict       = inventory.ErrConflict
)

// Service runs every stock-changing operation in its own transaction.
type Service struct {
	pool     *pgxpool.Pool
	strategy inventory.Strategy
	ttl      time.Duration
}

// NewService wires a service. ttl is how long a checkout holds stock before
// the expiry worker releases it.
func NewService(pool *pgxpool.Pool, strategy inventory.Strategy, ttl time.Duration) *Service {
	return &Service{pool: pool, strategy: strategy, ttl: ttl}
}

// Strategy returns the inventory strategy in use.
func (s *Service) Strategy() inventory.Strategy { return s.strategy }
