# Local verification · 27 December 2026

Docker Desktop, four CPUs, 2.815 GiB shared by k6, application services and monitoring. [Reproduction steps](../docs/walkthrough.md) · [Previous performance comparison](performance.md)

## Hot-product contention

100 virtual users attempted 1,000 purchases at one store with 100 units. The [k6 run](contention.json) produced 100 confirmations and 900 sold-out responses. It recorded 150.8 HTTP requests/second, 1,236 ms p95, zero unexpected errors and zero throttled attempts. The [database audit](contention-audit.json) found 100 sold, 100 unique confirmed orders, 100 matching successful payments, zero remaining holds and zero oversell.

These are local closed-loop measurements. They include polling and do not establish production throughput. The 5,000 mixed RPS and 250 ms p95 goals remain open.

## Catalog freshness

[100 probes](lag.json) with ten concurrent clients reported 250 ms median, 1,171 ms p95 and 1,326 ms maximum from reserve response to the first matching catalog read. The failed-probe rate was zero. The k6 Rate field named fails counts false samples of the negative predicate. All 100 probes returned false for failed_probe.

## Outages and recovery

[Recovery transcript](recovery.txt)

- Killing the projector before reservation left the cached quantity at eight while checkout confirmed. Restarting the projector brought the read model to seven.
- Pausing inventory for three seconds outlasted the process and Redis cache TTLs. The independent catalog still returned seven.
- With admission temporarily limited to one per second, the gateway emitted 429 with Retry-After. Retrying succeeded. The test restored normal admission.
- All four consumer groups quarantined one deliberately malformed entry. Redrive validated the corrected envelope and removed the selected entry for each group. A subsequent catalog history replay completed despite the malformed original.

## Incident review

[Grafana dashboard capture](dashboard.png)

**Why did checkout errors spike around 17:02 UTC?** During a controlled exercise, inventory was paused after successful reservations. Checkout timed out checking holds before payment. In [MCP evidence](incident.json), trace incident-PCBZMDZWH7QR7EZ4WINBHSF5Z6 links a gateway checkout 503 at 3,019 ms to the inventory hold check and its canceled context. Three checkout attempts returned 503. After inventory resumed, retries with the original keys confirmed all three orders.

The five-minute Prometheus query ending at 17:02:20 UTC found increases for the gateway and checkout 503 counters. The preceding window returned no matching series. This window spans two injections, including an earlier attempt to capture telemetry. Prometheus extrapolates counter increases. Do not add gateway and checkout series or interpret them as an exact number of customers. The three response codes in the report are the final exercise's client observations.

## Bonus coverage

The Go suite seeded three locations with 1, 2 and 5 units. A two-unit request skipped the closest store, reserved at the second and returned the same allocation on retry. A new request fell back to the third. After payment the second store reported two sales in the last hour and four units recommended. Kustomize rendered 14 Deployments, eight Services, two persistent claims, a ConfigMap and a Secret. No running Kubernetes cluster was available for a runtime test.
