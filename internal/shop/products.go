package shop

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// NewProduct is the input for CreateProduct.
type NewProduct struct {
	SKU        string `json:"sku"`
	Name       string `json:"name"`
	PricePaise int64  `json:"price_paise"`
	Stock      int    `json:"stock"`
}

// Product is a product with its current stock buckets.
type Product struct {
	ID         int64  `json:"product_id"`
	SKU        string `json:"sku"`
	Name       string `json:"name"`
	PricePaise int64  `json:"price_paise"`
	Available  int    `json:"available"`
	Reserved   int    `json:"reserved"`
	Sold       int    `json:"sold"`
}

func (p NewProduct) validate() error {
	switch {
	case strings.TrimSpace(p.SKU) == "" || len(p.SKU) > 64:
		return fmt.Errorf("%w: sku must be 1-64 characters", ErrInvalid)
	case strings.TrimSpace(p.Name) == "" || len(p.Name) > 200:
		return fmt.Errorf("%w: name must be 1-200 characters", ErrInvalid)
	case p.PricePaise < 0:
		return fmt.Errorf("%w: price_paise must be >= 0", ErrInvalid)
	case p.Stock < 0 || p.Stock > 10_000_000:
		return fmt.Errorf("%w: stock must be between 0 and 10,000,000", ErrInvalid)
	}
	return nil
}

// CreateProduct inserts a product and its inventory row together.
func (s *Service) CreateProduct(ctx context.Context, p NewProduct) (Product, error) {
	if err := p.validate(); err != nil {
		return Product{}, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Product{}, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	out := Product{SKU: p.SKU, Name: p.Name, PricePaise: p.PricePaise, Available: p.Stock}
	err = tx.QueryRow(ctx,
		`INSERT INTO products (sku, name, price_paise) VALUES ($1, $2, $3) RETURNING id`,
		p.SKU, p.Name, p.PricePaise).Scan(&out.ID)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return Product{}, ErrDuplicateSKU
	}
	if err != nil {
		return Product{}, err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO inventory (product_id, available) VALUES ($1, $2)`, out.ID, p.Stock); err != nil {
		return Product{}, err
	}
	return out, tx.Commit(ctx)
}

// GetProduct returns a product and its stock buckets.
func (s *Service) GetProduct(ctx context.Context, id int64) (Product, error) {
	var p Product
	err := s.pool.QueryRow(ctx,
		`SELECT p.id, p.sku, p.name, p.price_paise, i.available, i.reserved, i.sold
		   FROM products p JOIN inventory i ON i.product_id = p.id
		  WHERE p.id = $1`, id,
	).Scan(&p.ID, &p.SKU, &p.Name, &p.PricePaise, &p.Available, &p.Reserved, &p.Sold)
	if errors.Is(err, pgx.ErrNoRows) {
		return Product{}, ErrNotFound
	}
	return p, err
}
