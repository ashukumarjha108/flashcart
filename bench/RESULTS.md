# FlashCart load test results

Generated 2026-12-26 07:31 UTC by:

```
go run ./cmd/loadtest -buyers 2000 -stocks 100,2000 -runs 5 -modes service,http -db-max-conns 32 -http-conns 128 -optimistic-retries 8 -out bench -hardware Apple M4 (10-core CPU), 16 GB RAM, macOS -note Two other CPU-heavy builds ran on the same machine during this run (load average 7-12), so throughput is conservative.
```

- Hardware: Apple M4 (10-core CPU), 16 GB RAM, macOS (darwin/arm64, 10 logical CPUs)
- Note: Two other CPU-heavy builds ran on the same machine during this run (load average 7-12), so throughput is conservative.
- go1.27.5, PostgreSQL 17.5 (embedded: true; fsync=on, synchronous_commit=on, shared_buffers=128MB, isolation=read committed)
- Load generator, API and database share one machine. Pool: 32 connections. Optimistic strategy: up to 8 retries. HTTP mode: up to 128 client connections.
- Each cell is 5 runs on a fresh database; numbers are the median with the min–max range in brackets.
- Requests/s counts every request (accepted or rejected) over the wall time from releasing all buyers to the last response. Latency covers all requests, including time spent waiting for a pooled connection.

**Oversold units** = units in orders beyond the starting stock (from the database). **Counter drift** = units in orders minus the inventory's `reserved` counter; non-zero means the stock counters lost updates.

## 2,000 buyers, 100 units, in-process calls to the checkout service

| Strategy | Oversold units | Counter drift | Orders placed | Gave up | Retries | Requests/s | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| naive | 1900 | 1936 [1918–1944] | 2000 | 0 | 0 | 984 [825–1060] | 1155.4 [1046.1–1488.3] | 1945.0 [1790.7–2329.2] | 2012.7 [1858.4–2402.1] |
| pessimistic | 0 | 0 | 100 | 0 | 0 | 3359 [3066–3980] | 471.9 [389.8–526.2] | 580.5 [488.3–637.1] | 588.6 [497.5–647.1] |
| optimistic | 0 | 0 | 100 | 0 | 130 [130–131] | 4209 [3949–5599] | 399.0 [291.1–430.4] | 466.5 [349.5–496.2] | 472.2 [354.7–501.9] |
| conditional | 0 | 0 | 100 | 0 | 0 | 4476 [4129–6244] | 366.1 [240.9–401.5] | 437.1 [311.6–473.9] | 443.4 [318.0–479.6] |

## 2,000 buyers, 2,000 units, in-process calls to the checkout service

| Strategy | Oversold units | Counter drift | Orders placed | Gave up | Retries | Requests/s | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| naive | 0 | 1942 [1935–1946] | 2000 | 0 | 0 | 1088 [923–1124] | 1042.6 [953.8–1327.9] | 1754.1 [1713.8–2079.7] | 1822.8 [1766.2–2148.7] |
| pessimistic | 0 | 0 | 2000 | 0 | 0 | 1207 [1119–1323] | 970.5 [860.6–985.5] | 1593.0 [1444.7–1720.1] | 1643.0 [1495.6–1771.1] |
| optimistic | 0 | 0 | 2000 | 0 | 1999 | 807 [798–839] | 1315.1 [1252.7–1367.7] | 2354.1 [2263.8–2377.6] | 2452.6 [2356.1–2477.8] |
| conditional | 0 | 0 | 2000 | 0 | 0 | 1172 [1160–1236] | 913.3 [884.3–954.7] | 1632.7 [1533.2–1637.9] | 1691.1 [1598.1–1705.7] |

## 2,000 buyers, 100 units, through the HTTP API (JSON over loopback)

| Strategy | Oversold units | Counter drift | Orders placed | Gave up | Retries | Requests/s | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| naive | 1900 | 1940 [1932–1940] | 2000 | 0 | 0 | 1139 [1114–1176] | 917.9 [903.5–984.4] | 1675.5 [1622.9–1712.1] | 1742.1 [1683.5–1779.2] |
| pessimistic | 0 | 0 | 100 | 0 | 0 | 4975 [4644–5396] | 292.4 [268.9–324.6] | 386.5 [357.1–414.4] | 393.5 [365.5–422.8] |
| optimistic | 0 | 0 | 100 | 0 | 130 | 5553 [5289–5892] | 282.1 [267.9–291.7] | 347.6 [328.4–365.1] | 353.0 [334.1–371.3] |
| conditional | 0 | 0 | 100 | 0 | 0 | 5349 [5013–5837] | 280.9 [257.9–302.9] | 358.8 [330.8–384.2] | 365.2 [336.6–392.3] |

## 2,000 buyers, 2,000 units, through the HTTP API (JSON over loopback)

| Strategy | Oversold units | Counter drift | Orders placed | Gave up | Retries | Requests/s | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| naive | 0 | 1942 [1921–1950] | 2000 | 0 | 0 | 1163 [1146–1296] | 924.4 [821.9–938.9] | 1639.2 [1461.4–1660.4] | 1703.5 [1524.4–1724.5] |
| pessimistic | 0 | 0 | 2000 | 0 | 0 | 1179 [1147–1229] | 929.1 [880.8–962.3] | 1609.8 [1531.8–1678.6] | 1675.8 [1607.5–1730.0] |
| optimistic | 0 | 0 | 2000 | 0 | 1999 [1999–2006] | 804 [743–842] | 1297.0 [1239.3–1442.1] | 2364.7 [2236.6–2557.9] | 2457.5 [2344.3–2661.3] |
| conditional | 0 | 0 | 2000 | 0 | 0 | 977 [907–1084] | 1101.8 [971.6–1169.7] | 1944.8 [1764.9–2093.4] | 2024.4 [1829.6–2181.4] |
