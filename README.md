# Blinkut

[Evaluation walkthrough](docs/walkthrough.md) · [Resilience results](reports/resilience.md) · [Local Kubernetes](k8s/README.md)

Local festival-sale backend in Go 1.24. Each container runs one role from a shared binary. Only the gateway and local monitoring endpoints publish ports. Docker Desktop must run Linux containers.

## Start

```sh
docker compose build gateway
docker compose up -d --pull missing
docker compose ps
curl http://localhost:8080/ready
```

The first build downloads Go modules and the monitoring stack. Run `docker compose stop` to pause. The database and Redis stream use named volumes. Database initialization runs on first boot.

Local demo credentials are public and evaluation setup is enabled by default. Keep the stack on loopback. Before public hosting replace all database, JWT and service credentials, restrict monitoring and the Docker socket, add TLS and disable setup outside evaluation. Use the required test webhook secret only for evaluation. The optional .env file overrides Compose defaults in .env.example.

## API walkthrough

[OpenAPI](contracts/openapi.json) · [AsyncAPI and payload schemas](contracts/asyncapi.json)

```powershell
$api = 'http://127.0.0.1:8080/api'
$seed = Invoke-RestMethod "$api/eval/setup" -Method Post -ContentType application/json -Body '{"store_id":"demo","product_id":"tea","stock":10,"users":2}'
$headers = @{Authorization="Bearer $($seed.users[0].token)"}
$hold = Invoke-RestMethod "$api/cart/reserve" -Headers $headers -Method Post -ContentType application/json -Body '{"store_id":"demo","product_id":"tea","qty":1}'
$headers['Idempotency-Key'] = $hold.reservation_id
$order = Invoke-RestMethod "$api/checkout" -Headers $headers -Method Post -ContentType application/json -Body ($hold | ConvertTo-Json)
Start-Sleep 2
Invoke-RestMethod "$api/orders/$($order.id)" -Headers $headers
Invoke-RestMethod "$api/stores/demo/products" -Headers $headers
```

Tokens last 24 hours. Setup replaces a store-product generation, so use independent fixtures. Checkout accepts one reservation and a required key scoped to the user. Reuse the key for retries. Reserve accepts an optional key. Poll the order resource for settlement. A 409 means unavailable stock, invalid reservation state or key conflict. On 429 wait Retry-After seconds and retry as the same user.

The provider signs the exact bytes of {"event_id":"pay-123","order_id":"123","status":"SUCCEEDED"} or a FAILED result. X-Signature is t=<unix seconds>,v1=<lowercase hex HMAC-SHA256 of t + '.' + raw body>. Timestamp tolerance is five minutes. Redelivery uses the same event ID with a fresh timestamp.

## Consistency and recovery

- Inventory owns stock and holds. Unkeyed reservations wait one millisecond for peers on the same SKU. PostgreSQL locks that stock row once per batch of up to 64 requests, creates one hold and outbox event per success and writes the final balance once. Keyed requests use an advisory lock and a conditional update so retries still work after sellout. No cache can reject newly replenished stock. Database checks enforce available + held + sold = total and nonnegative counters. Every hold has a 120-second deadline. Confirmation and expiry lock the same hold before stock. The database clock decides which transition wins. Expired stock returns through a skip-locked sweeper.
- Checkout validates ownership outside the transaction. The winning insert creates both outbox records in a single statement. Unique constraints prevent duplicate orders. The order and payment request commit together. The provider deduplicates by order and retries signed callbacks. Checkout persists intermediate states before calling inventory. A lost confirmation response is safe to retry. Failures release holds. If expiry wins against a successful callback, the saga requests a refund and waits for the provider event.
- Each service has its own PostgreSQL database and login. One elected relay per database sends committed outbox rows in sequence to Redis Streams. Publication before marking sent allows duplicates. Groups reclaim abandoned messages. Consumers use inbox records, unique delivery IDs or increasing snapshot versions. Simulated notification delivery is recorded in the notification database.
- Redis Streams provides persistent history and consumer groups with a small local footprint. Broker and cache are independent. The events stream contains JSON in the body field. Inventory payload fields s, p, g and v mean store, product, generation and monotonically increasing version. The inventory aggregate ID encodes [store, product]. Payment request events belong to checkout. Payment outcomes belong to the provider. Do not compare versions across producers.
- Rebuild missing catalog rows with `docker compose run --rm --no-deps projector replay`. The replay reads retained stream history and ignores older versions. For broker data loss, pause relays, restore the broker or reset sent=false in each producer outbox and restart relays. Keep inbox tables. Stream and outbox retention are unbounded in this demo.
- The projector invalidates versioned cache keys after database commit. Catalog uses its own database, a bounded 100 ms process cache, two-second Redis cache, coalesced reads and a 30-second stale fallback. Catalog availability can lag. Only inventory authorizes sales.
- Admission uses a per-user route limit of 100/s and a Redis sorted waiting room per SKU. Queue entries age out after ten seconds. Default capacity is 800 admissions/s per SKU. During cache failure admission falls back to bounded HTTP concurrency. PostgreSQL pools keep four connections warm in inventory, checkout and payment. Pool ceilings are 12 for inventory and checkout, eight for payment and four elsewhere.
- Four workers each handle callback delivery and reconciliation using SKIP LOCKED. Workers and relays back off when idle. Consumers discard irrelevant messages before opening transactions. The catalog projector keeps only the highest version per SKU within a batch because inventory events contain absolute balances.
- At higher load watch the hot stock row, database WAL latency, pending payments and single relay per database. Keep stock authorization in PostgreSQL. Look at confirmed orders per second alongside RPS because order polling can inflate traffic.

## Verification

See [measured results and limitations](reports/README.md). See the [local optimization comparison](reports/performance.md) for the latest measurements. Run `./tests/saga.ps1` separately to exercise rejection and late-payment refunds. It temporarily recreates inventory and payment, then restores Compose defaults.

```powershell
go test ./...
$env:TEST_URL='http://127.0.0.1:8080/api'
go test -count=1 -v ./...
docker compose run --rm --no-deps k6 run --quiet /tests/load.js
./tests/audit.ps1
```

The default k6 workload uses 50 virtual users and 500 attempts for 100 units at one fresh store. It polls successful checkouts. Expected 409 and 429 responses are counted separately. The k6 oversell field counts excess accepted units. The PowerShell audit independently matches confirmed unit reservations for the latest hot fixture to orders and successful payments. Use this audit with unit quantities and no injected failures.

Run `docker compose run --rm --no-deps k6 run /tests/seed.js` to populate 500 stores × 20 products × 5 units. This resets those fixtures. For a separate 90% catalog workload run `docker compose run --rm --no-deps k6 run -e MIXED=true -e RAMP=true -e REPORT=ramp -e STOCK=50000 -e USERS=1000 /tests/load.js`. Arrival targets are iterations/s. Check actual RPS and dropped iterations. Use -e BASE_URL=https://host/api to target an authorized deployment. Results are written to reports. Local measurements do not certify deployment capacity.

## Operations

Open [Grafana](http://localhost:3000/d/blinkut) with the local initial admin/admin login. Prometheus listens on 9090 and Loki on 3100. Alloy reads Docker logs. Requests propagate X-Correlation-ID. HTTP logs retain slow requests (250 ms or longer), errors except routine 409s and a deterministic sample of other traces. RED metrics cover all requests. Search for the trace field across services.

Build the stdio MCP server with `go build -o blinkut.exe .` and configure an MCP client to run the absolute path to blinkut.exe with args ["mcp"]. Tools include metrics (PromQL), logs (LogQL), trace and investigate_checkout. Pass at as the RFC3339 end of the incident window, for example 20:05 with the date and time zone for a 20:03 spike. The investigation returns five minutes of evidence and the preceding baseline. Have the client cite traces and compare provider failures, admission responses and 5xx errors.

Inject a failure incident in PowerShell. Restore the default provider afterward.

```powershell
$env:FAIL_PERCENT='100'
docker compose up -d --no-deps payment
$env:EXPECT='FAILED'
go test -run TestAPI -count=1
Remove-Item Env:EXPECT,Env:FAIL_PERCENT
docker compose up -d --no-deps payment
```

For late payment recovery set TTL=2 on inventory and PAYMENT_DELAY_MS=3000 on payment, recreate both services and use EXPECT=REFUNDED. Restore both services afterward. For degraded reads, warm the catalog, stop inventory, fetch the catalog again and restart inventory.
