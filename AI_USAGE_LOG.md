# AI Usage Log

## Project

Blinkut flash-sale commerce platform: a distributed API and local deployment reference for inventory reservations, checkout, payment callbacks, catalog projection, and event-driven notifications.

## AI assistance

GitHub Copilot was used as a coding and documentation assistant during development and validation. The model was selected dynamically by the application. AI assistance included:

- Implementing and refining Go service code, Redis transactions, Redis Streams consumers, idempotency, reservation expiry, and checkout compensation.
- Creating API and event documentation, Docker Compose configuration, container build files, k6 load testing, and Prometheus/Grafana observability assets.
- Preparing Helm/Kubernetes deployment templates, TLS edge configuration, and Loki/Promtail log collection.
- Investigating test and runtime failures, correcting issues found during smoke tests, and writing this usage record.

## Human direction and decisions

- The project requirements and API/test-hook contract were supplied by the user.
- The user requested the implementation, architecture documentation, deployment guidance, and a public demo link.
- For the deployment follow-up, the user requested GCP deployment, chose to replace the existing demo backend, and explicitly kept the evaluation setup hook enabled for testing.
- The public evaluation endpoint is test-only and must not be used with customer data.

## Validation performed

- `go test ./...` and `go vet ./...` passed. The focused Redis-backed saga test passed against a temporary Redis instance. The full Redis-backed suite has a separate waiting-room assertion failure: `TestRedisWaitingRoomTicketIsRequiredWhenEnabled` received HTTP 429.
- Docker Compose configuration and Helm chart validation passed during deployment work.
- Public smoke tests completed evaluation setup, reservation, checkout, signed payment callback, order confirmation, delayed payment confirmation, and catalog projection.
- A five-minute cloud load test targeting 750 iterations/second measured 676 HTTP requests/second, 16.38 s p95, 7.97% HTTP failures, 5.04% functional errors, and zero observed oversells; thresholds failed. Expected sold-out 409 responses contribute to the HTTP failure metric.
- A reduced cloud run targeting 100 iterations/second passed configured thresholds at 232 HTTP requests/second, 336 ms p95, 0.034% HTTP failures, 0.067% functional errors, and zero observed oversells.
- Local Prometheus/Grafana and Loki/Promtail checks were completed during development.

## Limitations and review

- The public Cloud Run edge fronts private GKE services and managed Redis, but the 3,000 requests/second target has not been demonstrated.
- The evaluation setup hook is enabled on the public test deployment by user choice; the deployment is not suitable for real customer data.
- The Helm chart and Redis Sentinel configuration require production security, failover, backup, secret-management, and operational review before broader use.
- The payment worker is a mock provider, not a real payment integration.
- AI-generated code and configuration require review, testing, and operational approval before production use. No independent security audit or production readiness certification is claimed.

## Sensitive data

This log intentionally excludes credentials, tokens, webhook secrets, private URLs, and local environment-file contents.
