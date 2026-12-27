# Local k6 evidence

Windows Docker Desktop, Linux containers, 2.815 GiB memory limit. k6 shares the engine with PostgreSQL, Redis, the application and monitoring. These are closed-loop hot-product tests, not measurements of deployment capacity. No 5,000 RPS claim.

Each fixture has 500 users and 100 units. Each iteration attempts one reservation. Successful clients initiate payment and poll for confirmation. RPS and percentiles include polling. Expected sold-out and throttled responses are excluded from HTTP failures. No units were oversold across these runs.

| Run | VUs | RPS | p95 ms | HTTP failures | Client confirmations | Result |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| local | 50 | 91.30 | 1054 | 0.25% | 95 | Failed |
| repeat | 50 | 60.58 | 3057 | 2.58% | 58 | Failed |
| verified | 50 | 69.36 | 827 | 0.23% | 96 | Failed |
| baseline | 10 | 50.13 | 168 | 0% | 100 | Passed |
| steady | 50 | 72.84 | 1147 | 1.14% | 92 | Failed |

The first two runs preceded the advisory stock check change. The third coincided with stopping Grafana after the local rebuild. The last two ran after restoring the stack. See the matching JSON summaries. audit.json belongs to repeat. The remaining audit files share the run name.

The baseline database audit matched 100 sold, 100 confirmed orders, 100 successful payments and zero holds. The steady run immediately reconciled 94 sold and paid with six unexpired holds. Clients may time out after a database commit. The client acceptance counter alone cannot establish conservation. Stock checks and database audits are essential.

The first run showed five checkout 503s around the three-second internal deadline. After TTL, the five holds were available again. The second run recovered 41 units after expiry. Removing the stock write lock from advisory checkout validation did not eliminate tail latency. The 50-user scenario fails the zero-unexpected-error threshold. Profile gateway deadlines, database wait time and serial delivery throughput before sizing a deployment.

## Reproduce

Run from the repository root after startup. The audit uses the newest hot fixture. Do not run two tests concurrently.

```powershell
docker compose run --rm --no-deps k6 run -e VUS=10 -e REPORT=rerun10 --quiet /tests/load.js
./tests/audit.ps1
docker compose run --rm --no-deps k6 run -e REPORT=rerun50 --quiet /tests/load.js
./tests/audit.ps1
```

The Go API test also checked 64 simultaneous attempts for ten units, eight concurrent duplicate checkouts per winner, ownership, conflicting keys, negative quantities and unsigned callbacks. The separate PowerShell saga test observed FAILED and REFUNDED with the stock restored at catalog version 3 in each case.
