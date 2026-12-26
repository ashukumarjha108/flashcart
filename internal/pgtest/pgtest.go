// Package pgtest provides a real PostgreSQL server for integration tests and
// the load test.
//
// If FLASHCART_TEST_DATABASE_URL is set, it is used as an admin connection
// (CI points it at a postgres service container). Otherwise an embedded
// PostgreSQL 17 is downloaded once into <repo>/.cache/embedded-postgres and
// started on a free local port. Each caller gets its own throwaway database
// via NewDatabase, so tests can run in parallel without sharing state.
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/jackc/pgx/v5"
)

// EnvURL names the environment variable that selects an external server.
const EnvURL = "FLASHCART_TEST_DATABASE_URL"

// Server is a running PostgreSQL server with an admin connection URL.
type Server struct {
	AdminURL string
	Embedded bool
	stop     func() error
}

// Start returns a usable server: the external one from EnvURL when set,
// otherwise a freshly started embedded PostgreSQL 17. Postgres logs go to
// logw (pass io.Discard to silence them).
func Start(logw io.Writer) (*Server, error) {
	if u := os.Getenv(EnvURL); u != "" {
		return &Server{AdminURL: u, stop: func() error { return nil }}, nil
	}
	root, err := moduleRoot()
	if err != nil {
		return nil, err
	}
	port, err := freePort()
	if err != nil {
		return nil, err
	}
	base := filepath.Join(root, ".cache", "embedded-postgres")
	runtime := filepath.Join(base, fmt.Sprintf("run-%d-%s", os.Getpid(), randHex(4)))
	cfg := embeddedpostgres.DefaultConfig().
		Version(embeddedpostgres.V17).
		Port(uint32(port)).
		CachePath(filepath.Join(base, "cache")).
		RuntimePath(runtime).
		StartTimeout(60 * time.Second).
		StartParameters(map[string]string{"max_connections": "300"}).
		Logger(logw)
	pg := embeddedpostgres.NewDatabase(cfg)
	if err := pg.Start(); err != nil {
		_ = os.RemoveAll(runtime)
		return nil, fmt.Errorf("start embedded postgres: %w", err)
	}
	return &Server{
		AdminURL: fmt.Sprintf("postgres://postgres:postgres@localhost:%d/postgres?sslmode=disable", port),
		Embedded: true,
		stop: func() error {
			err := pg.Stop()
			_ = os.RemoveAll(runtime)
			return err
		},
	}, nil
}

// Stop shuts down an embedded server; it is a no-op for external servers.
func (s *Server) Stop() error { return s.stop() }

// NewDatabase creates an empty database and returns its URL plus a function
// that drops it again.
func (s *Server) NewDatabase(ctx context.Context) (string, func(), error) {
	name := "fc_" + randHex(6)
	admin, err := pgx.Connect(ctx, s.AdminURL)
	if err != nil {
		return "", nil, fmt.Errorf("connect admin: %w", err)
	}
	defer admin.Close(ctx)
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		return "", nil, fmt.Errorf("create database: %w", err)
	}
	u, err := url.Parse(s.AdminURL)
	if err != nil {
		return "", nil, err
	}
	u.Path = "/" + name
	drop := func() {
		c, err := pgx.Connect(context.Background(), s.AdminURL)
		if err != nil {
			return
		}
		defer c.Close(context.Background())
		_, _ = c.Exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	}
	return u.String(), drop, nil
}

func moduleRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("pgtest: go.mod not found above working directory")
		}
		dir = parent
	}
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
