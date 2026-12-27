# Local optimization results

Docker Desktop on Windows, 4 logical CPUs, 2.815 GiB engine memory. The same engine hosted k6, monitoring and all services. The admission limit, payment delays, TTL and durability settings stayed unchanged. These are short local trials, not capacity guarantees.

## Same hot SKU and same load script

50 VUs, 500 purchase attempts, 100 units and 400 expected conflicts per run. No throttling, unexpected errors or oversells. All 100 orders confirmed every time.

| JSON report | HTTP RPS | p95 ms | p99 ms | Run seconds | Orders/s |
|---|---:|---:|---:|---:|---:|
| before-perf (43df0aa) | 87.9 | 592 | 3081 | 22.55 | 4.4 |
| optimized (intermediate) | 124.1 | 584 | 1889 | 9.10 | 11.0 |
| hot1 | 164.5 | 522 | 838 | 5.77 | 17.3 |
| hot2 | 136.5 | 264 | 398 | 8.33 | 12.0 |
| hot3 | 197.5 | 239 | 354 | 4.80 | 20.9 |

Run time is total requests divided by HTTP RPS. Orders/s divides client-confirmed orders by that duration including polling and sold-out attempts. Each column's median is independent. Relative to the single fresh baseline, the median final run completed 3.9 times as many orders per second and the median of the three p95 values fell 55%. Only one run met 250 ms p95. Each hot*-audit.json reconciled 100 sold, 100 confirmed, 100 paid and zero held. See [earlier trials](README.md) for pre-change variation.

## Other workloads

- mixed.json used 50 VUs and 1,000 iterations, with 900 catalog reads and 100 purchase journeys. Including polls, it reached 156.6 HTTP RPS at 744 ms p95 and zero errors. The audit matched all 100 payments. The intermediate build (optimized-mixed.json) reached 213.2 RPS and 280 ms p95. The last pass did not reliably improve this workload.
- catalog.json used 50 VUs for 15 seconds against one warm store, with 500 rotating users. It reached 1,132 HTTP RPS at 111 ms p95 and zero errors. This is a cache-friendly workload.
- 5,000 mixed RPS remains unverified. The local engine shares CPU and memory with the client. Repeat with a separate generator before making deployment claims.

## Reproduce in PowerShell

Start Compose following the root README. Run sequentially because the audit reads the latest hot fixture. Each run uses a fresh SKU fixture. The commands below write new results. The catalog script overwrites catalog.json.

```powershell
docker compose run --rm --no-deps k6 run -e REPORT=rerun --quiet /tests/load.js
./tests/audit.ps1
docker compose run --rm --no-deps k6 run -e REPORT=rerun-mixed -e MIXED=true -e USERS=1000 --quiet /tests/load.js
./tests/audit.ps1
docker compose run --rm --no-deps k6 run --quiet /tests/catalog.js
```

Run the API suite with TEST_URL set, then run tests/saga.ps1 in isolation. Both payment rejection and late refund restored the unit at version 3. The API suite includes mixed quantities with an exhausted-stock idempotency retry, catalog convergence, one-SKU contention and duplicate checkout calls.
