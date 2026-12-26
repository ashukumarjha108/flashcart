# FlashCart load test results

Generated 2026-12-26 07:41 UTC by:

```
go run ./cmd/loadtest -buyers 2000 -stocks 2000 -runs 3 -strategies optimistic -modes service -optimistic-retries 1 -out bench/optimistic-retry-limit-1 -hardware Apple M4 (10-core CPU), 16 GB RAM, macOS -note Check: does any optimistic checkout need more than one retry? Other builds were running on the machine.
```

- Hardware: Apple M4 (10-core CPU), 16 GB RAM, macOS (darwin/arm64, 10 logical CPUs)
- Note: Check: does any optimistic checkout need more than one retry? Other builds were running on the machine.
- go1.27.5, PostgreSQL 17.5 (embedded: true; fsync=on, synchronous_commit=on, shared_buffers=128MB, isolation=read committed)
- Load generator, API and database share one machine. Pool: 32 connections. Optimistic strategy: up to 1 retries. HTTP mode: up to 128 client connections.
- Each cell is 3 runs on a fresh database; numbers are the median with the min–max range in brackets.
- Requests/s counts every request (accepted or rejected) over the wall time from releasing all buyers to the last response. Latency covers all requests, including time spent waiting for a pooled connection.

**Oversold units** = units in orders beyond the starting stock (from the database). **Counter drift** = units in orders minus the inventory's `reserved` counter; non-zero means the stock counters lost updates.

## 2,000 buyers, 2,000 units, in-process calls to the checkout service

| Strategy | Oversold units | Counter drift | Orders placed | Gave up | Retries | Requests/s | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| optimistic | 0 | 0 | 2000 | 0 | 1999 | 736 [732–769] | 1395.7 [1318.3–1433.6] | 2572.1 [2471.7–2596.0] | 2683.9 [2571.8–2701.3] |
