# Blinkut flash-sale platform

This repository now has two run modes:

* **Distributed reference deployment (recommended):** six independent Go services backed by Redis 7 and Redis Streams. This is the runnable multi-service architecture.
* **Legacy local core:** `go run .` without `SERVICE_ROLE` starts the original in-memory reference API for fast unit tests only. It is not safe behind multiple replicas.

## Start the multi-service deployment

Docker Compose is the complete local deployment. It runs an API gateway, inventory service, checkout service, catalog/read service, payment simulator, notification worker, and Redis Streams broker. Redis AOF persistence is enabled.

```sh
Copy-Item .env.example .env
# Set EVAL_ENABLED=true in .env for automated evaluation.
# Replace SERVICE_AUTH_TOKEN and Grafana credentials before exposing the deployment.
docker compose up --build -d
```

The public API is `http://localhost:8080`. Only the gateway port is published; service ports and Redis remain on the private Compose network. Set `AUTH_REQUIRED=true` (default in Compose) and send `Authorization: Bearer <token>` using a token returned by eval setup.

Enable Prometheus and Grafana with:

```sh
docker compose --profile observability up --build -d
```

Prometheus is at `http://localhost:9090`, Grafana at `http://localhost:3000`, and the provisioned **Blinkut flash sale** dashboard is available there. Default Grafana credentials are `admin` / `change-me`; override them in `.env`.

## Required API contract

The normative HTTP schemas are in [`openapi.yaml`](openapi.yaml); broker events are fully described in [`docs/events.md`](docs/events.md).

* `GET /api/stores/{storeId}/products` reads the independent catalog projection. The catalog consumes versioned stock events; it does not call inventory on reads.
* `POST /api/cart/reserve` accepts `{"store_id":"store-001","product_id":"hot-01","qty":1}` and returns `{"reservation_id":"..."}`. A sold-out item returns 409. The shared Redis token bucket returns 429 with `Retry-After` when shedding.
* `POST /api/checkout` accepts `{"reservation_id":"..."}` and requires an `Idempotency-Key`. It returns an order with `id`, `status: "PENDING_PAYMENT"`, and `payment_id`. Reusing a key with a different reservation returns 422.
* `POST /api/payments/webhook` verifies `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`. Successful payment confirms the hold; failed payment releases it. Duplicate callbacks are idempotent.
* `GET /api/orders/{id}` returns the order; successful payment changes `status` to `CONFIRMED`.
* `POST /api/eval/setup` is disabled unless `EVAL_ENABLED=true`. It accepts `{"store_id":"eval-store","product_id":"hot-01","stock":500,"users":10}` and returns `{"users":[{"id":"...","token":"..."}]}`. `AUTH_REQUIRED=true` uses those credentials for the client API.

Use the supplied development webhook secret `whsec_aiopen_r2_test` only for evaluation. Set `PAYMENT_WEBHOOK_SECRET` to a deployment-specific secret for any other environment.

### Optional flash waiting room

Set `WAITING_ROOM_ENABLED=true` to require a ticket for product reservations. Clients call `POST /api/waiting-room` with `store_id` and `product_id`, then poll `GET /api/waiting-room/{ticket}` until it returns 200/`ADMITTED`; include the ticket as `X-Waiting-Room-Ticket` on the reserve request. `WAITING_ROOM_CONCURRENCY` limits active tickets per product.

## Architecture and correctness

The external gateway routes to independent service processes. Inventory is the source of truth in Redis hashes. A Lua transaction serializes each reservation, confirmation, release, stock update, and corresponding Redis Stream append; stock cannot be reserved below zero even when multiple inventory API replicas race. Holds have TTLs and the expiration worker releases inventory and emits events. Shared idempotency keys are persisted in Redis.

Checkout is a saga: it persists the pending order and payment request atomically, the separate mock payment worker waits 0.5–3 seconds and sends a signed webhook (about 10% fail), and checkout confirms or compensates inventory. An expired hold moves the order to `FAILED`. Redis-backed consumer groups drive the catalog and notification workers; event IDs/version checks make retries harmless, and abandoned pending messages are reclaimed. The catalog rebuilds from the retained stream and `POST /api/ops/replay` replays the projection on the private catalog service network.

`AUTH_REQUIRED=true` enforces eval-issued Bearer credentials at the gateway; internal service calls use `SERVICE_AUTH_TOKEN`. The gateway never trusts a client-supplied internal token. Structured JSON logs preserve `X-Correlation-ID` across gateway, checkout, inventory, and payment. `GET /metrics` exports request/error counters and latency histograms; `POST /api/ops/ask` answers recent time-window questions from shared, one-minute route/status aggregates and returns the observed evidence. It retains one hour of metric data; older incidents need external log retention.

## Load test

[`loadtest/flash_sale.js`](loadtest/flash_sale.js) uses k6 against the deployment, seeds through the eval hook, exercises reservation → checkout → signed webhook, checks the catalog invariants, and reports HTTP requests/s, p95, HTTP failure and functional error rates, sold-out/shed counts, and oversell count. Each run uses distinct idempotency keys so rerunning against the same Redis data does not replay earlier requests. Defaults target 750 iterations/s (approximately 3,000 HTTP requests/s at four calls per iteration). Use synthetic stock greater than the expected accepted orders to sustain the full run:

```sh
k6 run --summary-export=summary.json `
  -e BASE_URL=http://localhost:8080 `
  -e STORE_ID=loadtest-store -e PRODUCT_ID=hot-01 `
  -e STOCK=1000000 loadtest/flash_sale.js
```

On Bash/macOS/Linux, replace the PowerShell backticks with `\` line continuations. Set `EVAL_ENABLED=true` before starting Compose. The test provisions one user token per maximum VU and works with `AUTH_REQUIRED=true`. Set `WAITING_ROOM_ENABLED=true` in both the deployment and k6 environment to exercise the queue.

## Non-production Google Cloud demo

For a low-cost public demo with a provider-managed HTTPS `run.app` URL, deploy the single-process in-memory API to Cloud Run:

```powershell
deploy\cloudrun\deploy.cmd <your-project-id> us-central1
```

The script builds locally, pushes an immutable timestamped image to Artifact Registry, and deploys one Cloud Run instance. At 1 vCPU and 512 MiB with CPU always allocated, compute is roughly $45–$50/month if continuously running in `us-central1`, before network egress, image storage, and other usage. Free-tier usage is shared across projects in the billing account and may already be consumed; budgets are alerts, not hard spending limits.

This mode is **not production-ready**: it uses the legacy in-memory API, one instance, and the test webhook secret. Orders, inventory, and eval-issued tokens are lost when the instance restarts. `EVAL_ENABLED=true` deliberately exposes the evaluation setup hook, so do not use this deployment for real customers or production data. It does not provide the distributed services, Redis durability, HA, or validated 3,000-RPS capacity of the Compose/Helm architecture.

## Kubernetes deployment

The Helm chart at [`deploy/helm/blinkut`](deploy/helm/blinkut) deploys the application services with horizontal pod autoscaling, pod disruption budgets, ingress/TLS support, network policies, probes, and optional Prometheus Operator resources. It does **not** provision Redis: use managed Redis with TLS, HA, backups, and credentials from a secret manager. The chart requires a pre-created runtime Secret with `REDIS_URL`, `SERVICE_AUTH_TOKEN`, and `PAYMENT_WEBHOOK_SECRET`; it never generates demo secrets.

```sh
docker build -t <registry>/blinkut:<tag> .
docker push <registry>/blinkut:<tag>

# Provision the blinkut-runtime Kubernetes Secret through your approved
# External Secrets Operator or Secrets Store CSI integration first.
helm upgrade --install blinkut deploy/helm/blinkut \
  --namespace blinkut --create-namespace \
  --set image.repository=<registry>/blinkut \
  --set image.tag=<immutable-image-tag> \
  --set secrets.existingSecret=blinkut-runtime \
  --set redis.useSentinel=false \
  --set ingress.enabled=true \
  --set ingress.host=blinkut.example.com \
  --set ingress.tls.enabled=true \
  --set ingress.tls.secretName=blinkut-tls \
  --set monitoring.serviceMonitor.enabled=true \
  --set monitoring.prometheusRule.enabled=true
```

The external Secret's `REDIS_URL` should use `rediss://` for managed Redis TLS. For a managed Sentinel endpoint, set `redis.useSentinel=true`, `redis.sentinelMasterName`, and `redis.sentinels`; provide Redis and Sentinel authentication values in the Secret as `REDIS_URL`, `REDIS_SENTINEL_USERNAME`, and `REDIS_SENTINEL_PASSWORD`. Enable the Prometheus Operator CRDs before enabling ServiceMonitor/PrometheusRule. Configure Alertmanager with a real notification receiver; alert rules alone do not deliver alerts.

For managed Redis endpoints that use a private certificate authority, include its PEM certificate in the runtime Secret as `REDIS_CA_CERT`; the Redis client uses that CA to verify the TLS connection.

Use an immutable image tag or digest and configure private-registry pull credentials with `image.pullSecrets`. Keep `EVAL_ENABLED=false`. The ingress TLS Secret must already contain a valid certificate for the configured host, or be provisioned by cert-manager. A domain, cloud load balancer, DNS, and certificate issuer must be configured outside this chart.

Compose can also use automatic HTTPS and retained logs:

```sh
docker compose --profile observability --profile edge up --build -d
```

Set `PUBLIC_HOST=blinkut.example.com` and ensure DNS points to the Compose host. Caddy provisions and renews the TLS certificate. Loki/Promtail retain container logs; Prometheus and Grafana use persistent volumes.

## Verify locally

```sh
go test -race ./...
go vet ./...
```
