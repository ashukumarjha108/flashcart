# FlashCart

A flash-sale checkout service in Go that never oversells.

When thousands of buyers hit "buy" on a few hundred units at the same moment, a checkout that reads the stock, checks it and writes it back will sell items that do not exist. FlashCart reserves stock inside a PostgreSQL transaction, makes retries safe with idempotency keys, releases unpaid reservations automatically and publishes events through a transactional outbox. It ships with four interchangeable stock-reservation strategies and a load test that measures each one, including the broken one.

Go 1.27 · PostgreSQL 17 · pgx v5 · standard-library `net/http` · `log/slog`

## Results

2,000 concurrent buyers, each buying one unit, released at the same instant. Five runs per row, each on a fresh database; numbers are medians. Measured end to end through the HTTP API on one laptop (Apple M4, 10 cores, 16 GB) with the load generator, API and PostgreSQL 17.5 on the same machine and two other CPU-heavy builds running, so treat throughput as conservative. Full tables, ranges and in-process numbers: [bench/RESULTS.md](bench/RESULTS.md).

**Sell-out: 2,000 buyers race for 100 units**

| Strategy | Units oversold | Orders placed | Requests/s | p99 latency |
|---|---:|---:|---:|---:|
| naive read-then-write | **1,900** (every run) | 2,000 | 1,139 | 1,742 ms |
| pessimistic `SELECT … FOR UPDATE` | 0 | 100 | 4,975 | 394 ms |
| optimistic version check | 0 | 100 | 5,553 | 353 ms |
| conditional `UPDATE … WHERE available >= qty` (default) | 0 | 100 | 5,349 | 365 ms |

**Everyone can buy: 2,000 buyers, 2,000 units**

| Strategy | Units oversold | Counter drift | Orders placed | Requests/s | p99 latency |
|---|---:|---:|---:|---:|---:|
| naive read-then-write | 0 | **1,942** | 2,000 | 1,163 | 1,704 ms |
| pessimistic `SELECT … FOR UPDATE` | 0 | 0 | 2,000 | 1,179 | 1,676 ms |
| optimistic version check | 0 | 0 | 2,000 | 804 | 2,458 ms |
| conditional `UPDATE … WHERE available >= qty` | 0 | 0 | 2,000 | 977 | 2,024 ms |

What the numbers show:

- **The naive strategy sold an item to every buyer**: 2,000 orders from 100 units in all 10 sell-out runs (in-process and over HTTP). With enough stock it did not oversell yet, but its counters lost about 1,940 updates, so inventory still showed units that had already been sold.
- **The three safe strategies sold exactly the stock, with zero counter drift, in all 60 of their runs.**
- **Sell-outs are mostly rejections.** In-process, pessimistic locking rejected more slowly (3,359 req/s against 4,476 for the conditional update) because every buyer, even one about to be turned away, waits for the row lock. Over HTTP the gap was smaller and the ranges overlap.
- **When everyone can buy, one hot row sets the ceiling** at roughly 1,200 orders/s in-process: each order holds that product's row lock until its commit is flushed. Optimistic concurrency was about 30% slower there because nearly every order's first attempt lost the race and retried once (1,999 retries for 2,000 orders; in a [separate check](bench/optimistic-retry-limit-1/RESULTS.md) with a retry limit of 1, none of 6,000 orders gave up). Over HTTP the conditional strategy measured lower than in-process (977 vs 1,172 req/s) while pessimistic did not; on a shared machine, treat differences under about 20% as noise.
- **Latency here is burst drain time.** All 2,000 requests start together against a 32-connection pool, so p99 is roughly how long the queue takes to empty, not the cost of one checkout.

Reproduce (about 4 minutes; downloads PostgreSQL 17 binaries, ~29 MB, into `.cache/` on first run):

```bash
go run ./cmd/loadtest -buyers 2000 -stocks 100,2000 -runs 5 -modes service,http
```

## How it works

```mermaid
flowchart LR
    buyer[Buyer] -->|POST /v1/checkout<br/>Idempotency-Key| api[HTTP API<br/>net/http + slog]
    psp[Payment provider] -->|POST /v1/webhooks/payment<br/>HMAC-SHA256 signed| api
    api --> shop[shop service]
    shop -->|one transaction per request| db[(PostgreSQL)]
    expiry[Expiry worker<br/>FOR UPDATE SKIP LOCKED] -->|release unpaid stock| db
    relay[Outbox relay<br/>FOR UPDATE SKIP LOCKED] -->|read unpublished events| db
    relay -->|at least once| sink[Event sink<br/>log today, broker later]
```

Stock for each product lives in three counters: `available`, `reserved` and `sold`. Units only move between them, so their sum stays equal to the stock that was added:

- **Checkout** moves units `available → reserved` and creates a `pending` order that expires after `RESERVATION_TTL`.
- **Payment webhook** moves them `reserved → sold` and marks the order `paid`.
- **Expiry worker** moves unpaid units `reserved → available` and marks the order `expired`.

A checkout is one transaction:

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant DB as PostgreSQL
    C->>A: POST /v1/checkout (Idempotency-Key: k)
    A->>DB: BEGIN
    A->>DB: INSERT INTO idempotency_keys (k) ON CONFLICT DO NOTHING
    alt k already committed by an earlier request
        A->>DB: SELECT stored response
        A-->>C: 201, same body, Idempotent-Replayed: true
    else k is new
        A->>DB: reserve stock (selected strategy), lines in product_id order
        A->>DB: INSERT order, order_items, outbox event
        A->>DB: UPDATE idempotency_keys SET response
        A->>DB: COMMIT
        A-->>C: 201 Created (pending until paid or expired)
    end
```

### The four strategies

Selected with `INVENTORY_STRATEGY`. All run inside the checkout transaction at PostgreSQL's default `READ COMMITTED` isolation.

| Strategy | What it does | Trade-off |
|---|---|---|
| `naive` | `SELECT available`, check in Go, `UPDATE … SET available = <computed value>` | **Broken on purpose.** Two buyers read the same value and the second write overwrites the first (a lost update). Kept to be measured. |
| `pessimistic` | `SELECT … FOR UPDATE`, check, `UPDATE available = available - qty` | Easy to reason about. Every buyer queues on the row lock, including the ones that will be rejected. |
| `optimistic` | Read `available` and `version` without locking, then `UPDATE … WHERE version = $read`; on a mismatch re-read and retry with jittered backoff (up to `OPTIMISTIC_MAX_RETRIES`) | No lock while reading. Good when conflicts are rare (many products); on a single hot row most first attempts lose and retry. |
| `conditional` (default) | One statement: `UPDATE … SET available = available - qty WHERE product_id = $1 AND available >= qty RETURNING available` | One round trip, no check in application code. PostgreSQL re-checks the `WHERE` against the newest row after waiting for a concurrent writer, so stock cannot go below zero. |

## Quickstart

With Docker:

```bash
docker compose up --build
```

Or with Go 1.27 and any PostgreSQL:

```bash
export DATABASE_URL='postgres://user:pass@localhost:5432/flashcart?sslmode=disable'
export WEBHOOK_SECRET='local-dev-webhook-secret-change-me'
go run ./cmd/server
```

The server applies its migrations on start and listens on `:8080`.

```bash
# Create a product with 100 units (prices are integer paise)
curl -s -X POST localhost:8080/v1/products \
  -d '{"sku":"SNEAKER-01","name":"Limited sneaker","price_paise":499900,"stock":100}'

# Check out. Retrying with the same Idempotency-Key returns the same order.
curl -s -X POST localhost:8080/v1/checkout \
  -H 'Idempotency-Key: 7d1f0c2a-order-1' \
  -d '{"customer_id":"cust_42","items":[{"product_id":1,"qty":1}]}'

# Simulate the payment provider: sign timestamp + "." + body with the webhook secret
SECRET='local-dev-webhook-secret-change-me'   # the server's WEBHOOK_SECRET
BODY='{"event_id":"evt_001","order_id":1,"status":"captured","amount_paise":499900}'
TS=$(date +%s)
SIG=$(printf '%s.%s' "$TS" "$BODY" | openssl dgst -sha256 -hmac "$SECRET" | awk '{print $NF}')
curl -s -X POST localhost:8080/v1/webhooks/payment \
  -H "X-Webhook-Timestamp: $TS" -H "X-Webhook-Signature: $SIG" -d "$BODY"
# {"outcome":"paid"}

curl -s localhost:8080/v1/orders/1     # status "paid"
curl -s localhost:8080/v1/products/1   # available 99, reserved 0, sold 1
```

## API

| Method and path | Purpose | Notable responses |
|---|---|---|
| `GET /healthz` | Database ping | `200`, `503` |
| `POST /v1/products` | Create a product with stock | `201`, `409 duplicate_sku` |
| `GET /v1/products/{id}` | Product with `available`, `reserved`, `sold` | `200`, `404` |
| `POST /v1/checkout` | Reserve stock, create a pending order. Requires `Idempotency-Key`. | `201` (replays add `Idempotent-Replayed: true`), `400`, `404 unknown_product`, `409 out_of_stock`, `422 idempotency_key_reused`, `503 write_conflict` (optimistic retries exhausted; retry with the same key) |
| `GET /v1/orders/{id}` | Order with lines and status | `200`, `404` |
| `POST /v1/webhooks/payment` | Signed payment event | `200` with `outcome`: `paid`, `duplicate_event`, `already_paid`, `refund_required`, `payment_failed`; `401 invalid_signature`; `422 amount_mismatch` |

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | required | PostgreSQL connection string |
| `WEBHOOK_SECRET` | required | HMAC secret shared with the payment provider (16+ characters) |
| `HTTP_ADDR` | `:8080` | Listen address |
| `INVENTORY_STRATEGY` | `conditional` | `naive`, `pessimistic`, `optimistic` or `conditional` |
| `OPTIMISTIC_MAX_RETRIES` | `8` | Retries before `503 write_conflict` |
| `RESERVATION_TTL` | `10m` | How long a pending order holds stock |
| `WEBHOOK_TOLERANCE` | `5m` | Allowed clock skew for webhook timestamps |
| `REQUEST_TIMEOUT` | `5s` | Per-request context deadline |
| `EXPIRY_INTERVAL` / `OUTBOX_INTERVAL` | `5s` / `1s` | Worker polling intervals |
| `IDEMPOTENCY_RETENTION` | `24h` | How long stored responses are kept |
| `DB_MAX_CONNS` | `20` | Connection pool size |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |

## Tests

```bash
go test -race ./...
```

The integration tests run against a real PostgreSQL. Locally they download and start an embedded PostgreSQL 17 (cached in `.cache/`); set `FLASHCART_TEST_DATABASE_URL` to use an existing server instead, which is what CI does with a `postgres:17` service container. Each test gets its own database. They cover:

- the three safe strategies selling exactly the stock to 200 concurrent buyers, and the naive one overselling;
- optimistic checkouts that run out of retries still leaving the counters correct;
- idempotency: replays are byte-identical, 30 simultaneous duplicates create one order, a reused key with a different body is rejected, a failed attempt does not burn the key;
- multi-item checkouts rolling back completely;
- payments: `reserved → sold`, duplicate events, second captures, amount mismatches;
- expiry: stock returns, late payments are flagged for refund, payments racing four expiry workers leave every order paid or expired with no unit lost, and workers share a backlog through `SKIP LOCKED` without double-releasing;
- the outbox: two relays publish 150 events exactly once in the no-failure case, and a sink failure is retried in order;
- the HTTP layer end to end, including signature and timestamp checks.

## Design decisions

- **Conditional update as the default.** It is a single statement, has no check-then-act gap in application code, and only locks the row from the `UPDATE` to commit. Pessimistic locking is equally correct but makes rejected buyers wait too.
- **`READ COMMITTED`, not `SERIALIZABLE`.** The safe strategies are correct at the default level because the contested state is one row and PostgreSQL re-checks the `WHERE` clause after a concurrent writer commits. `SERIALIZABLE` would also stop the naive bug, but turns contention into serialization failures (SQLSTATE 40001) that every client must retry.
- **Claim the idempotency key first.** The key row is inserted at the start of the transaction, so a duplicate request waits on the primary key instead of reserving stock a second time. The response is stored in the same transaction as the order, so nobody can see a key without its response. Rejected attempts (for example out of stock) roll back the key as well, so the client can retry with it. Stored responses are `JSON`, not `JSONB`, so replays are byte-identical.
- **Reserve first, sell on payment.** The buyer gets a hold rather than a sale, and abandoned checkouts give their stock back without manual cleanup. A payment that arrives after `expires_at` but before the worker has released the stock still succeeds, because the units are still reserved for that order. A payment after the release is accepted as `refund_required` and an event is emitted for the refund.
- **One lock order everywhere.** Transactions lock an order row first (if any) and then inventory rows in ascending `product_id`. Since no transaction waits for a lock that sorts before one it holds, checkout, payment and expiry cannot deadlock with each other.
- **`FOR UPDATE SKIP LOCKED` for workers.** Several expiry workers or outbox relays can run at once without blocking each other or processing the same row twice, and the expiry worker simply skips an order that a payment is updating.
- **Transactional outbox.** Events are written in the same transaction as the state change, so an event exists exactly when the change committed. The relay publishes at least once; consumers should de-duplicate by event ID. A failed publish stops the batch so later events do not overtake it.
- **Webhook signatures over timestamp and body.** `hex(HMAC-SHA256(secret, timestamp + "." + body))`, compared in constant time. Razorpay signs the raw body with HMAC-SHA256 the same way; adding the timestamp (as Stripe does) bounds how long a captured request can be replayed, and the `payment_events` table rejects replays inside that window.
- **Money as integer paise.** No floating point anywhere near prices.

## Limitations

- No authentication or rate limiting; `POST /v1/products` is open, which is fine for a demo and not for production.
- One hot product is capped by its single row lock (about 1,200 orders/s above). Splitting stock into several rows per product, or moving the counter to a faster store with periodic reconciliation, would raise the ceiling; neither is implemented.
- The outbox sink is a structured log line, not a real message broker.
- The payment provider is simulated; the webhook body is FlashCart's own format.
- The Dockerfile and `docker-compose.yml` were not run on the development machine (Docker was unavailable there); the server binary, migrations and every endpoint were exercised against PostgreSQL 17 directly.
- All benchmark numbers come from a single laptop shared with other work, with the load generator, API and database together. They show relative behaviour, not production capacity.

## Project layout

```
cmd/server         HTTP server, background workers, graceful shutdown
cmd/loadtest       concurrent-buyer benchmark that writes bench/
internal/inventory the four reservation strategies
internal/shop      checkout, idempotency, payments, expiry
internal/outbox    outbox writes and the relay
internal/webhook   HMAC signing and verification
internal/httpapi   routes, JSON handling, middleware
internal/store     connection pool and embedded SQL migrations
internal/pgtest    real PostgreSQL for tests (embedded or external)
integration        integration tests
```

## License

MIT. See [LICENSE](LICENSE).
