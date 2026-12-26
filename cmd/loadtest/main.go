// Command loadtest races many concurrent buyers for limited stock under each
// inventory strategy and records what happened: units oversold, successful
// orders, throughput, latency percentiles and optimistic retries.
//
// Every run gets a fresh, migrated database on a real PostgreSQL (embedded by
// default, or FLASHCART_TEST_DATABASE_URL). All buyers are released at the
// same instant. Results go to <out>/results.json and <out>/RESULTS.md.
//
//	go run ./cmd/loadtest -buyers 2000 -stocks 100,2000 -runs 5
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ashukumarjha108/flashcart/internal/httpapi"
	"github.com/ashukumarjha108/flashcart/internal/inventory"
	"github.com/ashukumarjha108/flashcart/internal/pgtest"
	"github.com/ashukumarjha108/flashcart/internal/shop"
	"github.com/ashukumarjha108/flashcart/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

type params struct {
	Buyers            int      `json:"buyers"`
	Stocks            []int    `json:"stocks"`
	Runs              int      `json:"runs_per_cell"`
	Strategies        []string `json:"strategies"`
	Modes             []string `json:"modes"`
	DBMaxConns        int32    `json:"db_max_conns"`
	HTTPConns         int      `json:"http_client_max_conns"`
	OptimisticRetries int      `json:"optimistic_max_retries"`
}

type environment struct {
	Hardware   string            `json:"hardware"`
	Note       string            `json:"note,omitempty"`
	GoVersion  string            `json:"go_version"`
	OSArch     string            `json:"os_arch"`
	NumCPU     int               `json:"num_cpu"`
	Postgres   string            `json:"postgres_version"`
	PGEmbedded bool              `json:"postgres_embedded"`
	PGSettings map[string]string `json:"postgres_settings"`
}

type runResult struct {
	WallMS        float64 `json:"wall_ms"`
	RequestsPerS  float64 `json:"requests_per_sec"`
	OK            int     `json:"ok"`
	OutOfStock    int     `json:"out_of_stock"`
	GaveUp        int     `json:"gave_up_after_retries"`
	Errors        int     `json:"errors"`
	FirstError    string  `json:"first_error,omitempty"`
	UnitsOrdered  int     `json:"units_ordered"`
	Oversold      int     `json:"oversold_units"`
	CounterDrift  int     `json:"counter_drift_units"`
	FinalAvail    int     `json:"final_available"`
	FinalReserved int     `json:"final_reserved"`
	Retries       int64   `json:"optimistic_retries"`
	P50MS         float64 `json:"p50_ms"`
	P95MS         float64 `json:"p95_ms"`
	P99MS         float64 `json:"p99_ms"`
	MaxMS         float64 `json:"max_ms"`
}

type stat struct {
	Median float64 `json:"median"`
	Min    float64 `json:"min"`
	Max    float64 `json:"max"`
}

type summary struct {
	RequestsPerS stat `json:"requests_per_sec"`
	P50MS        stat `json:"p50_ms"`
	P95MS        stat `json:"p95_ms"`
	P99MS        stat `json:"p99_ms"`
	Oversold     stat `json:"oversold_units"`
	CounterDrift stat `json:"counter_drift_units"`
	OK           stat `json:"ok"`
	GaveUp       stat `json:"gave_up_after_retries"`
	Retries      stat `json:"optimistic_retries"`
	Errors       stat `json:"errors"`
}

type cell struct {
	Mode     string      `json:"mode"`
	Strategy string      `json:"strategy"`
	Buyers   int         `json:"buyers"`
	Stock    int         `json:"stock"`
	Runs     []runResult `json:"runs"`
	Summary  summary     `json:"summary"`
}

type report struct {
	GeneratedAt time.Time   `json:"generated_at"`
	Command     string      `json:"command"`
	Environment environment `json:"environment"`
	Params      params      `json:"params"`
	Cells       []cell      `json:"cells"`
}

func main() {
	var (
		p                     params
		stocks, strats, modes string
		out, hardware, note   string
		dbMaxConns, retries   int
	)
	flag.IntVar(&p.Buyers, "buyers", 2000, "concurrent buyers per run, each buying 1 unit")
	flag.StringVar(&stocks, "stocks", "100,2000", "comma-separated starting stock levels (one scenario each)")
	flag.IntVar(&p.Runs, "runs", 5, "runs per (mode, stock, strategy) cell")
	flag.StringVar(&strats, "strategies", strings.Join(inventory.Names, ","), "strategies to compare")
	flag.StringVar(&modes, "modes", "service,http", "service: call the checkout service in-process; http: go through the HTTP API over loopback")
	flag.IntVar(&dbMaxConns, "db-max-conns", 32, "PostgreSQL pool size")
	flag.IntVar(&p.HTTPConns, "http-conns", 128, "max client connections in http mode")
	flag.IntVar(&retries, "optimistic-retries", 8, "max retries for the optimistic strategy")
	flag.StringVar(&out, "out", "bench", "output directory")
	flag.StringVar(&hardware, "hardware", "", "hardware description recorded with the results")
	flag.StringVar(&note, "note", "", "free-text note recorded with the results")
	flag.Parse()

	p.DBMaxConns, p.OptimisticRetries = int32(dbMaxConns), retries
	var err error
	if p.Stocks, err = parseInts(stocks); err != nil {
		log.Fatalf("-stocks: %v", err)
	}
	p.Strategies, p.Modes = split(strats), split(modes)
	for _, s := range p.Strategies {
		if _, err := inventory.New(s, retries); err != nil {
			log.Fatal(err)
		}
	}
	for _, m := range p.Modes {
		if m != "service" && m != "http" {
			log.Fatalf("unknown mode %q", m)
		}
	}

	pg, err := pgtest.Start(io.Discard)
	if err != nil {
		log.Fatal(err)
	}
	defer pg.Stop()
	ctx := context.Background()
	env, err := describe(ctx, pg, hardware, note)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("PostgreSQL %s (embedded=%v), %d CPUs", env.Postgres, env.PGEmbedded, env.NumCPU)

	// One discarded run to warm up the process and the database server.
	if _, err := runOnce(ctx, pg, p, "service", "conditional", 100); err != nil {
		log.Fatal(err)
	}

	rep := report{
		GeneratedAt: time.Now().UTC(),
		Command:     "go run ./cmd/loadtest " + strings.Join(os.Args[1:], " "),
		Environment: env,
		Params:      p,
	}
	for _, mode := range p.Modes {
		for _, stock := range p.Stocks {
			for _, strategy := range p.Strategies {
				c := cell{Mode: mode, Strategy: strategy, Buyers: p.Buyers, Stock: stock}
				for i := range p.Runs {
					r, err := runOnce(ctx, pg, p, mode, strategy, stock)
					if err != nil {
						log.Fatalf("%s/%s/%d run %d: %v", mode, strategy, stock, i+1, err)
					}
					c.Runs = append(c.Runs, r)
					log.Printf("%-7s stock=%-5d %-11s run %d: %6.0f req/s  ok=%-4d oversold=%-4d gave_up=%-4d p99=%.1fms",
						mode, stock, strategy, i+1, r.RequestsPerS, r.OK, r.Oversold, r.GaveUp, r.P99MS)
				}
				c.Summary = summarize(c.Runs)
				rep.Cells = append(rep.Cells, c)
			}
		}
	}

	if err := os.MkdirAll(out, 0o755); err != nil {
		log.Fatal(err)
	}
	js, _ := json.MarshalIndent(rep, "", "  ")
	if err := os.WriteFile(filepath.Join(out, "results.json"), append(js, '\n'), 0o644); err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(out, "RESULTS.md"), []byte(markdown(rep)), 0o644); err != nil {
		log.Fatal(err)
	}
	log.Printf("wrote %s and %s", filepath.Join(out, "results.json"), filepath.Join(out, "RESULTS.md"))
}

type outcome int

const (
	outOK outcome = iota
	outOutOfStock
	outGaveUp
	outError
)

func runOnce(ctx context.Context, pg *pgtest.Server, p params, mode, strategyName string, stock int) (runResult, error) {
	url, drop, err := pg.NewDatabase(ctx)
	if err != nil {
		return runResult{}, err
	}
	defer drop()
	pool, err := store.Connect(ctx, url, p.DBMaxConns)
	if err != nil {
		return runResult{}, err
	}
	defer pool.Close()
	if err := store.Migrate(ctx, pool); err != nil {
		return runResult{}, err
	}
	strategy, err := inventory.New(strategyName, p.OptimisticRetries)
	if err != nil {
		return runResult{}, err
	}
	svc := shop.NewService(pool, strategy, time.Hour)
	prod, err := svc.CreateProduct(ctx, shop.NewProduct{SKU: "FLASH-1", Name: "Flash sale item", PricePaise: 99900, Stock: stock})
	if err != nil {
		return runResult{}, err
	}
	if err := warmPool(ctx, pool, int(p.DBMaxConns)); err != nil {
		return runResult{}, err
	}

	var buy func(i int) (outcome, error)
	switch mode {
	case "service":
		buy = func(i int) (outcome, error) {
			_, err := svc.Checkout(ctx, fmt.Sprintf("buyer-%d", i), shop.CheckoutRequest{
				CustomerID: fmt.Sprintf("cust-%d", i), Items: []shop.Item{{ProductID: prod.ID, Qty: 1}},
			})
			switch {
			case err == nil:
				return outOK, nil
			case errors.Is(err, shop.ErrOutOfStock):
				return outOutOfStock, nil
			case errors.Is(err, shop.ErrConflict):
				return outGaveUp, nil
			default:
				return outError, err
			}
		}
	case "http":
		api := &httpapi.Server{
			Shop: svc, Pool: pool, Logger: slog.New(slog.DiscardHandler),
			WebhookSecret: []byte("loadtest-secret-not-used"), WebhookTolerance: time.Minute,
			RequestTimeout: 2 * time.Minute,
		}
		ts := httptest.NewServer(api.Handler())
		defer ts.Close()
		client := &http.Client{Transport: &http.Transport{
			MaxConnsPerHost: p.HTTPConns, MaxIdleConnsPerHost: p.HTTPConns, IdleConnTimeout: time.Minute,
		}}
		defer client.CloseIdleConnections()
		buy = func(i int) (outcome, error) {
			body := fmt.Sprintf(`{"customer_id":"cust-%d","items":[{"product_id":%d,"qty":1}]}`, i, prod.ID)
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/checkout", bytes.NewBufferString(body))
			req.Header.Set("Idempotency-Key", "buyer-"+strconv.Itoa(i))
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				return outError, err
			}
			msg, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			switch {
			case resp.StatusCode == http.StatusCreated:
				return outOK, nil
			case resp.StatusCode == http.StatusConflict && bytes.Contains(msg, []byte("out_of_stock")):
				return outOutOfStock, nil
			case resp.StatusCode == http.StatusServiceUnavailable && bytes.Contains(msg, []byte("write_conflict")):
				return outGaveUp, nil
			default:
				return outError, fmt.Errorf("HTTP %d: %s", resp.StatusCode, bytes.TrimSpace(msg))
			}
		}
	}

	n := p.Buyers
	lat := make([]time.Duration, n)
	outs := make([]outcome, n)
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			<-start
			t0 := time.Now()
			outs[i], errs[i] = buy(i)
			lat[i] = time.Since(t0)
		})
	}
	t0 := time.Now()
	close(start)
	wg.Wait()
	wall := time.Since(t0)

	r := runResult{WallMS: ms(wall), RequestsPerS: float64(n) / wall.Seconds()}
	for i, o := range outs {
		switch o {
		case outOK:
			r.OK++
		case outOutOfStock:
			r.OutOfStock++
		case outGaveUp:
			r.GaveUp++
		case outError:
			r.Errors++
			if r.FirstError == "" && errs[i] != nil {
				r.FirstError = errs[i].Error()
			}
		}
	}
	slices.Sort(lat)
	r.P50MS, r.P95MS, r.P99MS, r.MaxMS = ms(pct(lat, 50)), ms(pct(lat, 95)), ms(pct(lat, 99)), ms(lat[n-1])

	// Ground truth comes from the database, not from the responses.
	if err := pool.QueryRow(ctx,
		`SELECT coalesce(sum(qty), 0) FROM order_items WHERE product_id = $1`, prod.ID,
	).Scan(&r.UnitsOrdered); err != nil {
		return runResult{}, err
	}
	if err := pool.QueryRow(ctx,
		`SELECT available, reserved FROM inventory WHERE product_id = $1`, prod.ID,
	).Scan(&r.FinalAvail, &r.FinalReserved); err != nil {
		return runResult{}, err
	}
	r.Oversold = max(0, r.UnitsOrdered-stock)
	r.CounterDrift = r.UnitsOrdered - r.FinalReserved
	if sr, ok := strategy.(inventory.StatsReporter); ok {
		r.Retries = sr.Stats().Retries
	}
	return r, nil
}

// warmPool opens every pooled connection before timing starts.
func warmPool(ctx context.Context, pool *pgxpool.Pool, n int) error {
	conns := make([]*pgxpool.Conn, 0, n)
	defer func() {
		for _, c := range conns {
			c.Release()
		}
	}()
	for range n {
		c, err := pool.Acquire(ctx)
		if err != nil {
			return err
		}
		conns = append(conns, c)
	}
	return nil
}

func describe(ctx context.Context, pg *pgtest.Server, hardware, note string) (environment, error) {
	env := environment{
		Hardware: hardware, Note: note, GoVersion: runtime.Version(),
		OSArch: runtime.GOOS + "/" + runtime.GOARCH, NumCPU: runtime.NumCPU(),
		PGEmbedded: pg.Embedded, PGSettings: map[string]string{},
	}
	pool, err := store.Connect(ctx, pg.AdminURL, 1)
	if err != nil {
		return env, err
	}
	defer pool.Close()
	if err := pool.QueryRow(ctx, "SHOW server_version").Scan(&env.Postgres); err != nil {
		return env, err
	}
	for _, name := range []string{"max_connections", "shared_buffers", "synchronous_commit", "fsync", "default_transaction_isolation"} {
		var v string
		if err := pool.QueryRow(ctx, "SELECT current_setting($1)", name).Scan(&v); err != nil {
			return env, err
		}
		env.PGSettings[name] = v
	}
	return env, nil
}

func summarize(runs []runResult) summary {
	f := func(get func(runResult) float64) stat {
		v := make([]float64, len(runs))
		for i, r := range runs {
			v[i] = get(r)
		}
		slices.Sort(v)
		return stat{Median: median(v), Min: v[0], Max: v[len(v)-1]}
	}
	return summary{
		RequestsPerS: f(func(r runResult) float64 { return r.RequestsPerS }),
		P50MS:        f(func(r runResult) float64 { return r.P50MS }),
		P95MS:        f(func(r runResult) float64 { return r.P95MS }),
		P99MS:        f(func(r runResult) float64 { return r.P99MS }),
		Oversold:     f(func(r runResult) float64 { return float64(r.Oversold) }),
		CounterDrift: f(func(r runResult) float64 { return float64(r.CounterDrift) }),
		OK:           f(func(r runResult) float64 { return float64(r.OK) }),
		GaveUp:       f(func(r runResult) float64 { return float64(r.GaveUp) }),
		Retries:      f(func(r runResult) float64 { return float64(r.Retries) }),
		Errors:       f(func(r runResult) float64 { return float64(r.Errors) }),
	}
}

func markdown(rep report) string {
	var b strings.Builder
	e, p := rep.Environment, rep.Params
	fmt.Fprintf(&b, "# FlashCart load test results\n\n")
	fmt.Fprintf(&b, "Generated %s by:\n\n```\n%s\n```\n\n", rep.GeneratedAt.Format("2006-01-02 15:04 MST"), rep.Command)
	fmt.Fprintf(&b, "- Hardware: %s (%s, %d logical CPUs)\n", or(e.Hardware, "not recorded"), e.OSArch, e.NumCPU)
	if e.Note != "" {
		fmt.Fprintf(&b, "- Note: %s\n", e.Note)
	}
	fmt.Fprintf(&b, "- %s, PostgreSQL %s (embedded: %v; fsync=%s, synchronous_commit=%s, shared_buffers=%s, isolation=%s)\n",
		e.GoVersion, e.Postgres, e.PGEmbedded, e.PGSettings["fsync"], e.PGSettings["synchronous_commit"],
		e.PGSettings["shared_buffers"], e.PGSettings["default_transaction_isolation"])
	fmt.Fprintf(&b, "- Load generator, API and database share one machine. Pool: %d connections. Optimistic strategy: up to %d retries. HTTP mode: up to %d client connections.\n",
		p.DBMaxConns, p.OptimisticRetries, p.HTTPConns)
	fmt.Fprintf(&b, "- Each cell is %d runs on a fresh database; numbers are the median with the min–max range in brackets.\n", p.Runs)
	fmt.Fprintf(&b, "- Requests/s counts every request (accepted or rejected) over the wall time from releasing all buyers to the last response. Latency covers all requests, including time spent waiting for a pooled connection.\n\n")
	fmt.Fprintf(&b, "**Oversold units** = units in orders beyond the starting stock (from the database). **Counter drift** = units in orders minus the inventory's `reserved` counter; non-zero means the stock counters lost updates.\n")

	for _, mode := range p.Modes {
		for _, stock := range p.Stocks {
			label := "in-process calls to the checkout service"
			if mode == "http" {
				label = "through the HTTP API (JSON over loopback)"
			}
			fmt.Fprintf(&b, "\n## %s buyers, %s units, %s\n\n", comma(p.Buyers), comma(stock), label)
			fmt.Fprintf(&b, "| Strategy | Oversold units | Counter drift | Orders placed | Gave up | Retries | Requests/s | p50 ms | p95 ms | p99 ms |\n")
			fmt.Fprintf(&b, "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
			for _, c := range rep.Cells {
				if c.Mode != mode || c.Stock != stock {
					continue
				}
				s := c.Summary
				fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n",
					c.Strategy, rng(s.Oversold, 0), rng(s.CounterDrift, 0), rng(s.OK, 0), rng(s.GaveUp, 0), rng(s.Retries, 0),
					rng(s.RequestsPerS, 0), rng(s.P50MS, 1), rng(s.P95MS, 1), rng(s.P99MS, 1))
				if s.Errors.Max > 0 {
					fmt.Fprintf(&b, "\nNote: %s had %v unexpected errors in its worst run.\n\n", c.Strategy, s.Errors.Max)
				}
			}
		}
	}
	return b.String()
}

// rng prints "median [min–max]", or just the value when all runs agree.
func rng(s stat, decimals int) string {
	f := func(v float64) string { return strconv.FormatFloat(v, 'f', decimals, 64) }
	if s.Min == s.Max {
		return f(s.Median)
	}
	return fmt.Sprintf("%s [%s–%s]", f(s.Median), f(s.Min), f(s.Max))
}

func pct(sorted []time.Duration, p int) time.Duration {
	idx := (len(sorted)*p+99)/100 - 1 // nearest-rank
	return sorted[max(0, min(idx, len(sorted)-1))]
}

func median(sorted []float64) float64 {
	n := len(sorted)
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func comma(n int) string {
	s := strconv.Itoa(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

func or(s, def string) string {
	if s == "" {
		return def
	}
	return s
}

func split(s string) []string {
	var out []string
	for _, f := range strings.Split(s, ",") {
		if f = strings.TrimSpace(f); f != "" {
			out = append(out, f)
		}
	}
	return out
}

func parseInts(s string) ([]int, error) {
	var out []int
	for _, f := range split(s) {
		n, err := strconv.Atoi(f)
		if err != nil || n < 0 {
			return nil, fmt.Errorf("bad number %q", f)
		}
		out = append(out, n)
	}
	return out, nil
}
