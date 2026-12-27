# Blinkut Architecture

## 1. Overview

Blinkut is a distributed flash-sale commerce reference for 500 dark stores and 20 hot products. The implementation uses independent Go service processes, Redis 7 as the shared state store and event broker, and Redis Streams consumer groups for asynchronous updates.

The primary deployment is Docker Compose. It exposes only the gateway publicly and keeps Redis and service-to-service endpoints on the private Compose network.

```mermaid
flowchart LR
    Client[Client] -->|Bearer auth| Gateway[API Gateway]

    Gateway --> Catalog[Catalog / Read Service]
    Gateway --> Inventory[Inventory Service]
    Gateway --> Checkout[Checkout Service]
    Gateway -->|Payment webhook| Checkout

    Inventory --> Redis[(Redis 7<br/>State + Streams)]
    Checkout --> Redis
    Catalog --> Redis
    Checkout -->|Internal HTTP| Inventory
    Gateway -->|Internal HTTP| Inventory
    Gateway -->|Internal HTTP| Checkout
    Gateway -->|Internal HTTP| Catalog

    Redis --> Payment[Payment Worker]
    Redis --> Notification[Notification Worker]
    Payment -->|Signed callback| Gateway

    Gateway --> Prometheus[Prometheus]
    Gateway --> Grafana[Grafana]
    Inventory --> Prometheus
    Checkout --> Prometheus
    Catalog --> Prometheus
```

## GCP Deployment View

The GCP deployment places the public edge on Cloud Run and keeps the gateway, application services, and Redis on private network paths.

```mermaid
flowchart LR
    Client[Client or load tester] -->|HTTPS| Edge[Cloud Run Caddy edge]
    Edge -->|Private egress| Connector[Serverless VPC Access connector]
    Connector --> InternalLB[Internal GKE gateway service]

    subgraph VPC[Private VPC]
        subgraph GKE[GKE Autopilot cluster]
            Gateway[API Gateway]
            Catalog[Catalog read model]
            Inventory[Inventory source of truth]
            Checkout[Checkout saga]
            Payment[Delayed payment worker]
            Notification[Notification worker]
        end
        Redis[(Memorystore Redis<br/>TLS and AUTH<br/>state and Redis Streams)]
    end

    InternalLB --> Gateway
    Gateway --> Catalog
    Gateway --> Inventory
    Gateway --> Checkout
    Checkout -->|Confirm or release reservation| Inventory

    Inventory -->|Atomic stock update and outbox| Redis
    Checkout -->|Orders and payment requests| Redis
    Redis -. stock and order events .-> Catalog
    Redis -. domain events .-> Notification
    Redis -. payment.requested .-> Payment
    Payment -->|Signed payment webhook| Checkout
```

## 2. Services

| Service | Responsibility |
|---|---|
| Gateway | Public HTTP entry point, authentication, rate limiting, route proxying, correlation IDs, metrics, and waiting-room integration |
| Inventory | Source of truth for `(store_id, product_id)` stock and reservation state |
| Catalog | Independent cached read model projected from stock events |
| Checkout | Order and payment saga, idempotency mappings, webhook handling, and compensation |
| Payment | Mock delayed payment provider; emits signed success or failure callbacks |
| Notification | Redis Streams consumer that records idempotent event deliveries |
| Redis | Atomic state transitions, reservation expiry, idempotency records, outbox streams, caches, rate limits, and waiting-room state |

The legacy mode, selected when `SERVICE_ROLE` is unset, runs the in-memory core in one process for unit tests and local experiments. It is not used by the distributed deployment.

## 3. Public Contracts

The normative HTTP contract is [`openapi.yaml`](openapi.yaml). Broker schemas are documented in [`docs/events.md`](docs/events.md), Redis entity relationships in [`docs/data-model.md`](docs/data-model.md), and architecture trade-offs in [`docs/trade-offs.md`](docs/trade-offs.md).

Core routes:

- `GET /api/stores/:storeId/products`
- `POST /api/cart/reserve`
- `POST /api/checkout`
- `POST /api/payments/webhook`
- `GET /api/orders/:id`
- `POST /api/eval/setup`

Evaluation setup is disabled unless `EVAL_ENABLED=true`. It seeds stock and creates bearer tokens for automated tests. Checkout and reservation idempotency use `Idempotency-Key`; payment webhooks use the timestamped HMAC-SHA256 signature contract.

## 4. Inventory and Reservation Model

Inventory state is stored in Redis hashes keyed by store and product:

```text
blinkut:stock:{store_id}:{product_id}
  on_hand
  reserved
  available
  version
```

Reservations are stored in a Redis hash and also indexed by a sorted-set expiry deadline:

```text
blinkut:reservations
blinkut:reservations-expiry
```

Lua scripts perform the stock check, available-stock decrement, reserved-stock increment, reservation persistence, idempotency update, expiry registration, and event append in one atomic transaction. Therefore, concurrent reservations cannot oversell.

Confirmation consumes the hold by reducing both `reserved` and `on_hand`. Release and expiry reduce `reserved` and restore `available`. Each transition is idempotent or returns a conflict for an invalid state transition.

```mermaid
stateDiagram-v2
    [*] --> Pending: Reserve
    Pending --> Confirmed: Payment success
    Pending --> Cancelled: Explicit release
    Pending --> Expired: TTL elapsed
    Pending --> Failed: Payment failure
    Confirmed --> [*]
    Cancelled --> [*]
    Expired --> [*]
    Failed --> [*]
```

## 5. Checkout Saga

Checkout is implemented as a persisted saga:

1. The checkout service validates that the reservation is pending and unexpired.
2. A Lua transaction atomically:
   - stores the order in `PENDING_PAYMENT`;
   - stores the checkout idempotency mapping;
   - maps the reservation to the order;
   - writes the payment request;
   - emits `order.created` and `payment.requested`.
3. The payment worker reads `blinkut:payment-requests`, waits 0.5–3 seconds, and calls the signed webhook.
4. Successful payment confirms the reservation, then updates and emits the confirmed order.
5. Failed payment or an expired reservation releases the hold and moves the order to `FAILED`.
6. Duplicate checkout keys and duplicate webhooks return the existing terminal result or replay state without repeating transitions.

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant CO as Checkout
    participant I as Inventory
    participant P as Payment Worker

    C->>G: POST /api/cart/reserve
    G->>I: Authenticated internal reserve
    I-->>G: reservation_id
    G-->>C: reservation_id

    C->>G: POST /api/checkout + Idempotency-Key
    G->>CO: Create saga
    CO-->>G: PENDING_PAYMENT + payment_id
    G-->>C: Order

    CO->>P: payment.requested
    P-->>CO: Signed payment webhook
    CO->>I: Confirm or release reservation
    I-->>CO: Reservation transition
    CO-->>C: CONFIRMED or FAILED via order lookup
```

## 6. Event Backbone and Outbox

Redis Streams are the event backbone. The main stream is `blinkut:events`, and payment requests use `blinkut:payment-requests`.

State mutations and event appends occur in the same Redis Lua transaction. This avoids a database-outbox dual-write gap. Events use:

- `event_id`: idempotent delivery identity;
- `event_type`: domain event name;
- `aggregate_id`: aggregate identity;
- `sequence`: aggregate-local ordering;
- `correlation_id`: distributed tracing context;
- `data`: typed event payload;
- Redis stream ID: broker-wide offset.

Consumers use Redis consumer groups. They acknowledge after projection or processing, and pending entries are reclaimed after 15 seconds. Catalog projection application is guarded by stock version so stale or reordered events cannot regress state. Notification delivery uses an event-ID inbox marker.

The catalog rebuilds from the retained event stream at startup and supports replay through the private catalog replay endpoint.

## 7. Catalog Read Model

The catalog service maintains a Redis-backed projection of product stock. Public catalog reads do not call inventory; they serve the projection directly.

`stock.changed` events update the projection only when the event version is newer than the projection version for the same `(store_id, sku)`. Replay rebuilds or refreshes the projection without relying on inventory reads.

The catalog remains available if inventory request handling is slow or unavailable because it has already projected stock and answers independent read requests.

## 8. Spike Protection

The deployment has several independent load-shedding controls:

- A shared Redis token bucket applies write rate limits across gateway replicas.
- The gateway returns `429` with `Retry-After` when the configured write capacity is exceeded.
- `WAITING_ROOM_ENABLED=true` introduces a FIFO admission step for flash products.
- Waiting-room capacity is bounded by `WAITING_ROOM_CONCURRENCY`.
- Checkout and reservation idempotency prevent duplicate work after retries.
- Lua operations keep each stock transition short and atomic.
- The catalog is decoupled from inventory for read availability.
- Redis AOF persistence provides local recovery with `appendfsync everysec`.

The waiting-room contract requires a ticket issued by `POST /api/waiting-room`, admission polling, and submission of `X-Waiting-Room-Ticket` with reservation requests.

## 9. Authentication and Correlation

When `AUTH_REQUIRED=true`, eval-issued bearer tokens authenticate public client requests. Gateway setup and payment webhook routes have dedicated authorization behavior: setup is additionally gated by `EVAL_ENABLED`, and webhooks are authenticated with HMAC-SHA256 instead of a bearer token.

The gateway strips client-supplied `X-Service-Token` headers and adds `SERVICE_AUTH_TOKEN` for internal calls. Internal service tokens are not exposed to public clients.

Every request receives or preserves an `X-Correlation-ID`. The gateway propagates it through inventory, checkout, payment, events, logs, and metrics. JSON logs include `level`, `service`, `correlation_id`, `method`, `path`, `status`, and `duration_ms`.

## 10. Observability and Operations

Prometheus scrapes gateway, inventory, checkout, and catalog `/metrics` endpoints. Exported data includes request and error counters, route status information, latency histograms, and Redis-backed one-minute aggregates.

Grafana is provisioned with the Blinkut flash-sale dashboard. Docker Compose optionally starts Prometheus and Grafana under the `observability` profile.

`POST /api/ops/ask` provides the repository's AI-ops diagnostic interface. It answers time-window questions, including questions about checkout error spikes, using Redis-backed route/status aggregates and recent structured log evidence. Aggregate retention is one hour; durable incident investigation requires external log and metrics retention.

```mermaid
flowchart LR
    Services[Go Services] -->|JSON logs| Stdout[Container Logs]
    Services -->|RED metrics| Prometheus
    Prometheus --> Grafana
    Redis -->|Minute aggregates| Ops[AI Ops /ask]
    Stdout -->|External retention| Ops
```

## 11. Failure and Recovery Behavior

| Failure | Behavior |
|---|---|
| Duplicate reservation request | Idempotency mapping returns the existing reservation |
| Duplicate checkout request | Idempotency mapping returns the existing order or conflict |
| Duplicate payment webhook | Existing terminal transition is unchanged |
| Reservation expires | Expiry worker restores stock and moves the hold to expired |
| Payment failure | Checkout releases the reservation and marks the order failed |
| Reservation expires during payment | Checkout compensates the hold and marks the order failed |
| Consumer interrupted after read before acknowledge | Pending-entry reclaim reprocesses the event |
| Catalog restart | Catalog rebuilds from the retained Redis stream |
| Redis unavailable | State-changing and event operations fail safely; catalog requests may depend on its cached projection |

## 12. Deployment and Scaling

Docker Compose provides gateway, inventory, checkout, catalog, payment, notification, Redis, optional Prometheus, optional Grafana, Loki log retention, and an HTTPS Caddy edge. The Helm chart deploys application services with HPA, PDB, ingress/TLS, network policies, probes, and optional Prometheus Operator resources. It requires an externally provisioned runtime Secret and managed Redis; it does not install a Redis cluster.

The gateway publishes port `8080`; Redis and service ports remain private. Gateway, inventory, checkout, and catalog can conceptually scale horizontally because state and coordination are in Redis. All Lua operations assume a single Redis data node and cannot be used unchanged with Redis Cluster without hash-slot partitioning.

Redis uses AOF persistence with `appendfsync everysec` in Compose. Kubernetes deployments must provide managed Redis with HA, TLS, backups, and credentials through an external secret manager. The client can connect to a managed Redis primary or Sentinel endpoint. Lua operations remain intentionally optimized for Redis without Redis Cluster hash-slot partitioning.

## 13. Load Testing

`loadtest/flash_sale.js` runs a k6 ramping arrival-rate scenario through the eval setup, reserve, checkout, signed webhook, and catalog read flow. It reports:

- HTTP requests per second;
- p95 latency;
- HTTP failure rate;
- functional error rate;
- sold-out and shed counts;
- oversell count.

The test assigns unique idempotency keys per run, so rerunning against existing Redis state does not replay earlier test requests.

The repository includes a short local smoke result, but no public deployment result or 3,000 requests-per-second production benchmark is claimed.

## 14. Remaining External Operational Requirements

The repository now includes deployment assets for TLS, HA Redis, secrets, autoscaling, logs, metrics, and network isolation. The following external choices still require the operator:

- Supply a real payment provider and PCI-compliant integration.
- Configure DNS and a real TLS certificate or cert-manager.
- Back Redis data and object snapshots with organization-specific RPO/RTO policies.
- For cross-region or Redis Cluster operation, partition Lua keys and replace Redis Streams with an appropriately partitioned broker.
- Connect the Helm chart to an approved secret manager, identity provider, container registry, and external observability backend.
- Tune HPA, Redis resources, waiting-room capacity, and load limits against measured production traffic.
# Blinkut Architecture

## 1. Overview

Blinkut is a distributed flash-sale commerce reference for 500 dark stores and 20 hot products. The implementation uses independent Go service processes, Redis 7 as the shared state store and event broker, and Redis Streams consumer groups for asynchronous updates.

The primary deployment is Docker Compose. It exposes only the gateway publicly and keeps Redis and service-to-service endpoints on the private Compose network.

```mermaid
flowchart LR
    Client[Client] -->|Bearer auth| Gateway[API Gateway]

    Gateway --> Catalog[Catalog / Read Service]
    Gateway --> Inventory[Inventory Service]
    Gateway --> Checkout[Checkout Service]
    Gateway -->|Payment webhook| Checkout

    Inventory --> Redis[(Redis 7<br/>State + Streams)]
    Checkout --> Redis
    Catalog --> Redis
    Checkout -->|Internal HTTP| Inventory
    Gateway -->|Internal HTTP| Inventory
    Gateway -->|Internal HTTP| Checkout
    Gateway -->|Internal HTTP| Catalog

    Redis --> Payment[Payment Worker]
    Redis --> Notification[Notification Worker]
    Payment -->|Signed callback| Gateway

    Gateway --> Prometheus[Prometheus]
    Gateway --> Grafana[Grafana]
    Inventory --> Prometheus
    Checkout --> Prometheus
    Catalog --> Prometheus
```

## 2. Services

| Service | Responsibility |
|---|---|
| Gateway | Public HTTP entry point, authentication, rate limiting, route proxying, correlation IDs, metrics, and waiting-room integration |
| Inventory | Source of truth for `(store_id, product_id)` stock and reservation state |
| Catalog | Independent cached read model projected from stock events |
| Checkout | Order and payment saga, idempotency mappings, webhook handling, and compensation |
| Payment | Mock delayed payment provider; emits signed success or failure callbacks |
| Notification | Redis Streams consumer that records idempotent event deliveries |
| Redis | Atomic state transitions, reservation expiry, idempotency records, outbox streams, caches, rate limits, and waiting-room state |

The legacy mode, selected when `SERVICE_ROLE` is unset, runs the in-memory core in one process for unit tests and local experiments. It is not used by the distributed deployment.

## 3. Public Contracts

The normative HTTP contract is [`openapi.yaml`](openapi.yaml). Broker schemas are documented in [`docs/events.md`](docs/events.md).

Core routes:

- `GET /api/stores/:storeId/products`
- `POST /api/cart/reserve`
- `POST /api/checkout`
- `POST /api/payments/webhook`
- `GET /api/orders/:id`
- `POST /api/eval/setup`

Evaluation setup is disabled unless `EVAL_ENABLED=true`. It seeds stock and creates bearer tokens for automated tests. Checkout and reservation idempotency use `Idempotency-Key`; payment webhooks use the timestamped HMAC-SHA256 signature contract.

## 4. Inventory and Reservation Model

Inventory state is stored in Redis hashes keyed by store and product:

```text
blinkut:stock:{store_id}:{product_id}
  on_hand
  reserved
  available
  version
```

Reservations are stored in a Redis hash and also indexed by a sorted-set expiry deadline:

```text
blinkut:reservations
blinkut:reservations-expiry
```

Lua scripts perform the stock check, available-stock decrement, reserved-stock increment, reservation persistence, idempotency update, expiry registration, and event append in one atomic transaction. Therefore, concurrent reservations cannot oversell.

Confirmation consumes the hold by reducing both `reserved` and `on_hand`. Release and expiry reduce `reserved` and restore `available`. Each transition is idempotent or returns a conflict for an invalid state transition.

```mermaid
stateDiagram-v2
    [*] --> Pending: Reserve
    Pending --> Confirmed: Payment success
    Pending --> Cancelled: Explicit release
    Pending --> Expired: TTL elapsed
    Pending --> Failed: Payment failure
    Confirmed --> [*]
    Cancelled --> [*]
    Expired --> [*]
    Failed --> [*]
```

## 5. Checkout Saga

Checkout is implemented as a persisted saga:

1. The checkout service validates that the reservation is pending and unexpired.
2. A Lua transaction atomically:
   - stores the order in `PENDING_PAYMENT`;
   - stores the checkout idempotency mapping;
   - maps the reservation to the order;
   - writes the payment request;
   - emits `order.created` and `payment.requested`.
3. The payment worker reads `blinkut:payment-requests`, waits 0.5–3 seconds, and calls the signed webhook.
4. Successful payment confirms the reservation, then updates and emits the confirmed order.
5. Failed payment or an expired reservation releases the hold and moves the order to `FAILED`.
6. Duplicate checkout keys and duplicate webhooks return the existing terminal result or replay state without repeating transitions.

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant CO as Checkout
    participant I as Inventory
    participant P as Payment Worker

    C->>G: POST /api/cart/reserve
    G->>I: Authenticated internal reserve
    I-->>G: reservation_id
    G-->>C: reservation_id

    C->>G: POST /api/checkout + Idempotency-Key
    G->>CO: Create saga
    CO-->>G: PENDING_PAYMENT + payment_id
    G-->>C: Order

    CO->>P: payment.requested
    P-->>CO: Signed payment webhook
    CO->>I: Confirm or release reservation
    I-->>CO: Reservation transition
    CO-->>C: CONFIRMED or FAILED via order lookup
```

## 6. Event Backbone and Outbox

Redis Streams are the event backbone. The main stream is `blinkut:events`, and payment requests use `blinkut:payment-requests`.

State mutations and event appends occur in the same Redis Lua transaction. This avoids a database-outbox dual-write gap. Events use:

- `event_id`: idempotent delivery identity;
- `event_type`: domain event name;
- `aggregate_id`: aggregate identity;
- `sequence`: aggregate-local ordering;
- `correlation_id`: distributed tracing context;
- `data`: typed event payload;
- Redis stream ID: broker-wide offset.

Consumers use Redis consumer groups. They acknowledge after projection or processing, and pending entries are reclaimed after 15 seconds. Catalog projection application is guarded by stock version so stale or reordered events cannot regress state. Notification delivery uses an event-ID inbox marker.

The catalog rebuilds from the retained event stream at startup and supports replay through the private catalog replay endpoint.

## 7. Catalog Read Model

The catalog service maintains a Redis-backed projection of product stock. Public catalog reads do not call inventory; they serve the projection directly.

`stock.changed` events update the projection only when the event version is newer than the projection version for the same `(store_id, sku)`. Replay rebuilds or refreshes the projection without relying on inventory reads.

The catalog remains available if inventory request handling is slow or unavailable because it has already projected stock and answers independent read requests.

## 8. Spike Protection

The deployment has several independent load-shedding controls:

- A shared Redis token bucket applies write rate limits across gateway replicas.
- The gateway returns `429` with `Retry-After` when the configured write capacity is exceeded.
- `WAITING_ROOM_ENABLED=true` introduces a FIFO admission step for flash products.
- Waiting-room capacity is bounded by `WAITING_ROOM_CONCURRENCY`.
- Checkout and reservation idempotency prevent duplicate work after retries.
- Lua operations keep each stock transition short and atomic.
- The catalog is decoupled from inventory for read availability.
- Redis AOF persistence provides local recovery with `appendfsync everysec`.

The waiting-room contract requires a ticket issued by `POST /api/waiting-room`, admission polling, and submission of `X-Waiting-Room-Ticket` with reservation requests.

## 9. Authentication and Correlation

When `AUTH_REQUIRED=true`, eval-issued bearer tokens authenticate public client requests. Gateway setup and payment webhook routes have dedicated authorization behavior: setup is additionally gated by `EVAL_ENABLED`, and webhooks are authenticated with HMAC-SHA256 instead of a bearer token.

The gateway strips client-supplied `X-Service-Token` headers and adds `SERVICE_AUTH_TOKEN` for internal calls. Internal service tokens are not exposed to public clients.

Every request receives or preserves an `X-Correlation-ID`. The gateway propagates it through inventory, checkout, payment, events, logs, and metrics. JSON logs include `level`, `service`, `correlation_id`, `method`, `path`, `status`, and `duration_ms`.

## 10. Observability and Operations

Prometheus scrapes gateway, inventory, checkout, and catalog `/metrics` endpoints. Exported data includes request and error counters, route status information, latency histograms, and Redis-backed one-minute aggregates.

Grafana is provisioned with the Blinkut flash-sale dashboard. Docker Compose optionally starts Prometheus and Grafana under the `observability` profile.

`POST /api/ops/ask` provides the repository's AI-ops diagnostic interface. It answers time-window questions, including questions about checkout error spikes, using Redis-backed route/status aggregates and recent structured log evidence. Aggregate retention is one hour; durable incident investigation requires external log and metrics retention.

```mermaid
flowchart LR
    Services[Go Services] -->|JSON logs| Stdout[Container Logs]
    Services -->|RED metrics| Prometheus
    Prometheus --> Grafana
    Redis -->|Minute aggregates| Ops[AI Ops /ask]
    Stdout -->|External retention| Ops
```

## 11. Failure and Recovery Behavior

| Failure | Behavior |
|---|---|
| Duplicate reservation request | Idempotency mapping returns the existing reservation |
| Duplicate checkout request | Idempotency mapping returns the existing order or conflict |
| Duplicate payment webhook | Existing terminal transition is unchanged |
| Reservation expires | Expiry worker restores stock and moves the hold to expired |
| Payment failure | Checkout releases the reservation and marks the order failed |
| Reservation expires during payment | Checkout compensates the hold and marks the order failed |
| Consumer interrupted after read before acknowledge | Pending-entry reclaim reprocesses the event |
| Catalog restart | Catalog rebuilds from the retained Redis stream |
| Redis unavailable | State-changing and event operations fail safely; catalog requests may depend on its cached projection |

## 12. Deployment and Scaling

Docker Compose provides gateway, inventory, checkout, catalog, payment, notification, Redis, optional Prometheus, and optional Grafana services.

The gateway publishes port `8080`; Redis and service ports remain private. Gateway, inventory, checkout, and catalog can conceptually scale horizontally because state and coordination are in Redis. All Lua operations assume a single Redis data node and cannot be used unchanged with Redis Cluster without hash-slot partitioning.

Redis uses AOF persistence with `appendfsync everysec`. Production scaling and resilience require Redis HA, backups, TLS, secrets management, broker retention/partition planning, and external telemetry retention.

## 13. Load Testing

`loadtest/flash_sale.js` runs a k6 ramping arrival-rate scenario through the eval setup, reserve, checkout, signed webhook, and catalog read flow. It reports:

- HTTP requests per second;
- p95 latency;
- HTTP failure rate;
- functional error rate;
- sold-out and shed counts;
- oversell count.

The test assigns unique idempotency keys per run, so rerunning against existing Redis state does not replay earlier test requests.

The repository includes a short local smoke result, but no public deployment result or 3,000 requests-per-second production benchmark is claimed.

## 14. Production Limitations

This is a distributed working reference, not a certified public production deployment:

- Redis is a single point of failure in Compose.
- AOF every-second flush trades a bounded recovery window for throughput.
- Redis Lua spans several keys and is intended for a single node.
- The mock payment provider is local and not a real payment network.
- Container logs and metrics need external durable storage.
- Redis Streams do not replace a partitioned production broker for multi-region operation.
- Waiting-room and rate-limit behavior must be tuned and tested against the actual public topology.
- Real Kubernetes, service mesh, secrets, TLS, Redis HA, and data backup manifests are outside this local reference.
