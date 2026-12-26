package pgtest

import (
	"context"
	"io"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestProbe(t *testing.T) {
	s, err := Start(io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	ctx := context.Background()
	u, drop, err := s.NewDatabase(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer drop()
	c, err := pgx.Connect(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	var v string
	if err := c.QueryRow(ctx, "SHOW server_version").Scan(&v); err != nil {
		t.Fatal(err)
	}
	t.Logf("server_version=%s url=%s", v, u)
}
