# Evaluation walkthrough

## Start and verify

Run Docker Compose as described in the [README](../README.md). Use a clean PowerShell session with the default local settings. The live evaluation routes remain unchanged. Run tests individually. The recovery and incident scripts intentionally interrupt the **local** cluster and need exclusive access.

```powershell
go build -o blinkut.exe .
$env:TEST_URL='http://127.0.0.1:8080/api'
go test -count=1 -v ./...
./tests/saga.ps1
./tests/recovery.ps1
./tests/incident.ps1
docker compose run --rm --no-deps k6 run --quiet /tests/lag.js
docker compose run --rm --no-deps k6 run --quiet -e REPORT=contention -e VUS=100 -e USERS=1000 /tests/load.js
./tests/audit.ps1
```

The API suite validates the nearest available store, restock arithmetic, conflicting keys, duplicate checkout, authorization and mixed quantities. The saga test exercises failure and late payment. The lag test runs ten simultaneous buyers on independent fixtures, polls every 50 ms and measures elapsed time from reservation response until the new balance is visible through the gateway. This includes the next poll and network time. Each probe leaves a temporary hold until TTL.

## Fulfilment and replenishment

Setup accepts optional lat and lon together. Coordinates are stored per store and reused across products. Only geocoded stores participate. The new route requires a bearer token and Idempotency-Key. It uses great-circle distance, breaks ties by store ID and locks the closest qualifying stock row. It never splits a reservation. Retries return the original allocation. Checkout, payment and expiry work exactly as for store-specific reservations.

```powershell
$api='http://127.0.0.1:8080/api'
$seed=Invoke-RestMethod "$api/eval/setup" -Method Post -ContentType application/json -Body '{"store_id":"south","product_id":"saffron","stock":2,"users":1,"lat":12.93,"lon":77.62}'
$h=@{Authorization="Bearer $($seed.users[0].token)";'Idempotency-Key'=[guid]::NewGuid().ToString()}
$hold=Invoke-RestMethod "$api/cart/nearest" -Method Post -Headers $h -ContentType application/json -Body '{"product_id":"saffron","qty":2,"lat":12.94,"lon":77.61}'
$order=Invoke-RestMethod "$api/checkout" -Headers $h -Method Post -ContentType application/json -Body ($hold|ConvertTo-Json)
Start-Sleep 3
Invoke-RestMethod "$api/orders/$($order.id)" -Headers $h
Invoke-RestMethod "$api/stores/$($hold.store_id)/restock" -Headers $h | ConvertTo-Json
```

The restock endpoint counts confirmed units over the previous 60 minutes for the current fixture generation. It suggests max(0, 2 × units sold − available). Two units sold and zero remaining gives four suggested units. This is a simple velocity forecast with no supplier lead-time inputs. Historical orders from before the confirmed_at migration are excluded. The demo uses the same bearer authentication as catalog. Limit sales analytics to staff before using real store data.

## Failure recovery

The recovery script kills the projector with SIGKILL, settles a purchase during the outage, verifies stale reads and restarts the projector. It then pauses inventory beyond both cache TTLs, lowers admission to one request per second and verifies retry. Finally it sends one corrupt test entry into the local events stream. Each group moves its copy to dead:GROUP and acknowledges the original in a Redis script. The script supplies a corrected example event on stdin and checks removal of each dead letter.

The four groups are projector, payment, checkout and notification. Each dead letter stores group, original Redis stream ID, raw body and error. Unsupported versions, malformed envelopes and invalid routing fields go straight to quarantine. Transient database and broker errors remain pending for reclamation. Replay from retained history skips malformed originals.

```powershell
docker compose exec -T broker redis-cli XREVRANGE dead:projector + - COUNT 5
Get-Content -Raw corrected.json | docker compose exec -T projector /blinkut redrive projector DLQ_ID
```

Replace DLQ_ID with the dead-letter stream ID. Review the corrected envelope against AsyncAPI, preserving event_id and aggregate version. Redrive publishes to the shared stream and removes the selected dead letter atomically. All groups can receive the corrected event. Deduplication and projection versions guard against repeated effects. Never fabricate payment confirmations to resolve missing evidence.

## Architecture questions

- **Consistency.** The inventory writer serializes by stock row. Committed holds, sold counts and outbox snapshots share one transaction. Cached lists are eventually consistent. A displayed quantity is never a purchase guarantee.
- **Hardest race.** A paid callback can arrive while the expiry worker owns the hold. Both paths lock the hold then stock. PostgreSQL evaluates the deadline after the wait. A successful retry sees the terminal state. When expiry wins, payment is refunded and stock is never sold twice.
- **Broker.** Redis Streams supports independent groups, pending-message recovery and retained replay with modest local overhead. The broker has its own AOF volume. The database outbox survives broker downtime. At-least-once delivery requires unique order, charge and notification records.
- **At 10×.** Watch database lock waits on the hottest SKU, WAL latency, relay backlog, worker saturation and projection lag. Increasing replicas alone cannot parallelize a single locked balance. Partition independent products first and preserve per-key ordering. Backpressure must be reported separately from sold-out responses.
- **Operations.** Open the Blinkut Grafana dashboard and inspect gateway errors by route, payment outcomes, worker queues and projection lag. The incident script pauses inventory after three reservations and queries the MCP tool for the five-minute failure window and previous baseline. Use the trace tool to connect individual checkout failures to service logs. Verify that retries create exactly one paid order per hold.
