# Feature Status

**Last updated:** 2026-12-28

“Implemented” means the feature exists in the code/configuration; it does not imply production readiness or that target load capacity has been independently certified.

## Mandatory requirements

| ID | Feature | Status | Evidence and remaining work |
|---|---|---|---|
| M1 | Service boundaries, API contracts, event schemas, authentication | **Implemented** | Separate gateway, inventory, checkout, catalog, payment, and notification processes; OpenAPI and event schema documentation; bearer auth at the gateway and internal service-token checks. |
| M2 | Inventory source of truth, TTL reservations, no oversell | **Implemented; production scale unverified** | Redis Lua scripts atomically reserve, confirm, release, and emit events. The focused Redis-backed concurrency/saga test passed; cloud load runs observed zero oversells, but did not meet the target throughput. |
| M3 | Idempotent checkout saga, payment, compensation and timeout | **Implemented; production scale unverified** | Order/payment request persistence, delayed mock payment worker, signed webhook, confirmation/release compensation, and expiry handling are implemented. Cloud smoke tests reached `CONFIRMED` via signed webhook and delayed worker; a real payment-provider integration is not included. |
| M4 | Outbox, event-driven projection, idempotent consumers, replay | **Implemented; latency target unmeasured** | Redis state changes and stream appends use the same Lua transaction; consumer groups reclaim pending messages; event IDs and stock versions guard duplicate/stale processing; catalog replay is available. A smoke test verified catalog projection, but no production “within seconds” SLA is claimed. |
| M5 | Spike controls, waiting room, rate limiting, independent catalog reads | **Implemented; capacity unverified** | Shared Redis rate limiting, optional FIFO waiting room, shed responses, and event-updated catalog projection are present. Reduced-load thresholds passed; the target-production spike capacity remains unverified. |
| M6 | Load test with RPS, p95, errors, oversell count | **Partially validated; target failed** | The cloud 750-iteration/s run measured 676 HTTP requests/s, 16.38 s p95, 7.97% HTTP failures, 5.04% functional errors, and zero oversells. A reduced run measured 232 requests/s, 336 ms p95, 0.034% HTTP failures, 0.067% functional errors, and zero oversells. The 3,000 requests/s target was not demonstrated. |
| M7 | Correlated logs, RED metrics, dashboard, AI operations diagnosis | **Partially implemented** | Structured logs, correlation IDs, Prometheus metrics, Grafana dashboard, and Loki/Promtail collection are configured. `/api/ops/ask` analyzes retained one-minute route/status aggregates for up to an hour; it does not query Loki logs or provide an LLM-backed copilot/MCP diagnosis. |

## Good-to-have requirements

| ID | Feature | Status | Evidence and remaining work |
|---|---|---|---|
| G1 | Chaos test: interrupt a consumer and show recovery | **Partially implemented** | Consumer pending-entry reclamation exists. A repeatable chaos test that kills a consumer mid-flow and demonstrates recovery has not been run. |
| G2 | Dead-letter queue and replay tool | **Partially implemented** | Catalog projection can be replayed from retained events. A general dead-letter queue, inspection workflow, and operator replay tool are not implemented. |

## Bonus features

| Feature | Status | Evidence and remaining work |
|---|---|---|
| Nearest-store fulfillment | **Not implemented** | No location model or nearest-in-stock selection is present. |
| Restock suggestions from sales velocity | **Not implemented** | No sales-velocity model or restock recommendation endpoint/job is present. |
| Kubernetes/Helm deployment | **Deployed; production readiness unverified** | GKE Autopilot and managed Redis are running; the Helm chart supports application deployments, ingress/TLS, HPA/PDB, external secrets, and optional Prometheus Operator alerts. |

## Deployment and verification

- The public Cloud Run edge routes through a VPC Access connector to private GKE services and managed Redis. The public URL is `https://blinkut-demo-pxdgyhvnbq-uc.a.run.app`.
- All six GKE service deployments were ready after the payment worker fix. Cloud smoke tests verified setup, reservation, checkout, signed and delayed payment confirmation, and catalog projection.
- The public evaluation setup hook remains enabled for testing by explicit user choice; do not use this deployment with real customer data.
- `go test ./...`, `go vet ./...`, and the focused Redis-backed concurrency/saga test passed. The full Redis-backed suite has a separate failure in `TestRedisWaitingRoomTicketIsRequiredWhenEnabled`, which received HTTP 429.
- The full cloud load test failed its throughput, latency, HTTP-error, and functional-error thresholds. No public 3,000-RPS capacity claim is made.

## Production readiness

**Not production-certified.** The evaluation hook is exposed on the current test deployment, and the full target load test failed. Before production use, disable the evaluation hook, complete security and recovery reviews, integrate a real payment provider, and pass representative load/chaos tests against the target infrastructure.
