// Command server runs the FlashCart HTTP API plus its two background
// workers: reservation expiry and the outbox relay.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/ashukumarjha108/flashcart/internal/config"
	"github.com/ashukumarjha108/flashcart/internal/httpapi"
	"github.com/ashukumarjha108/flashcart/internal/inventory"
	"github.com/ashukumarjha108/flashcart/internal/outbox"
	"github.com/ashukumarjha108/flashcart/internal/shop"
	"github.com/ashukumarjha108/flashcart/internal/store"
)

func main() {
	if err := run(); err != nil {
		slog.Error("server stopped with error", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return err
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(logger)

	// Cancelled on SIGINT/SIGTERM; everything below shuts down from this.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	startCtx, cancelStart := context.WithTimeout(ctx, 30*time.Second)
	defer cancelStart()
	pool, err := store.Connect(startCtx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := store.Migrate(startCtx, pool); err != nil {
		return err
	}

	strategy, err := inventory.New(cfg.Strategy, cfg.OptimisticMaxRetries)
	if err != nil {
		return err
	}
	svc := shop.NewService(pool, strategy, cfg.ReservationTTL)
	api := &httpapi.Server{
		Shop:             svc,
		Pool:             pool,
		Logger:           logger,
		WebhookSecret:    []byte(cfg.WebhookSecret),
		WebhookTolerance: cfg.WebhookTolerance,
		RequestTimeout:   cfg.RequestTimeout,
	}
	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           api.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      cfg.RequestTimeout + 5*time.Second,
		IdleTimeout:       60 * time.Second,
	}

	// Workers get their own context so they stop only after HTTP has drained.
	workerCtx, stopWorkers := context.WithCancel(context.Background())
	defer stopWorkers()
	var wg sync.WaitGroup
	expiry := &shop.ExpiryWorker{
		Service: svc, Interval: cfg.ExpiryInterval, Batch: 500,
		KeyRetention: cfg.IdempotencyRetention, Logger: logger,
	}
	relay := &outbox.Relay{
		Pool: pool, Sink: outbox.LogSink{Logger: logger},
		BatchSize: 100, Interval: cfg.OutboxInterval, Logger: logger,
	}
	wg.Go(func() { expiry.Run(workerCtx) })
	wg.Go(func() { relay.Run(workerCtx) })

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()
	logger.Info("flashcart listening", "addr", cfg.HTTPAddr, "strategy", strategy.Name(),
		"reservation_ttl", cfg.ReservationTTL.String())

	select {
	case err := <-serveErr:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		logger.Info("shutting down")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	err = srv.Shutdown(shutdownCtx) // stop accepting, wait for in-flight requests
	stopWorkers()
	wg.Wait()
	logger.Info("shutdown complete")
	return err
}
