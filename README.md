# Blinkut inventory and checkout core

A dependency-free Go reference service for the festival-night launch. It seeds 500 stores with 20 hot products and 5 units of each product per store: 50,000 units total.

## Run

```sh
go run .
```

The service listens on `:8080`. `PORT` overrides the port and `RESERVATION_TTL` sets the hold lifetime (default `2m`). The seed data is in memory and resets on restart.

## API

Read the freshest local stock snapshot:

```sh
curl 'localhost:8080/v1/stock?store_id=store-001&sku=hot-01'
```

Reserve all requested lines atomically. Every request must include a stable, unique `Idempotency-Key`; retries with the same normalized basket return the original reservation:

```sh
curl -X POST localhost:8080/v1/reservations \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: checkout-123' \
  -d '{"store_id":"store-001","lines":[{"sku":"hot-01","quantity":2},{"sku":"hot-02","quantity":1}]}'
```

Confirm a reservation to consume stock:

```sh
curl -X POST localhost:8080/v1/reservations/RESERVATION_ID/confirm
```

Cancel a pending reservation with `DELETE /v1/reservations/RESERVATION_ID`. Unconfirmed reservations release their holds when the TTL expires. `PUT /v1/inventory/{storeID}/{sku}` accepts `{"on_hand": 7}` for shelf-count adjustments and refuses counts below already reserved units.

Subscribe to stock deltas with `GET /v1/stock/events` (Server-Sent Events). Events carry a monotonically increasing sequence and per-item version. Slow consumers may miss buffered deltas; clients should reconnect and fetch a fresh snapshot rather than treating events as a durable log.

## Guarantees and production boundary

The in-process lock makes reservation, confirmation, cancellation, and stock adjustment atomic within one service process. It prevents overselling under concurrent checkouts, supports idempotent retries, keeps stock reads current, and avoids holding the whole request open for downstream payment work.

This is a runnable core/reference, not a multi-instance deployment: its inventory, reservations, and idempotency records are volatile and local to one process. Do not run multiple replicas behind a load balancer and expect shared stock correctness. The stock-adjustment endpoint has no authentication and is for local development only; do not expose this service publicly. For production, move each `(store_id, sku)` record and idempotency record to a shared durable store; enforce the reserve/confirm/release transitions transactionally or with an atomic script, and publish versioned deltas through a durable outbox/stream. Partition or route by store to distribute contention, put checkout behind a horizontally scaled API tier, and load-test at or above the observed 3,000 RPS before the event. The SSE feed is a low-latency projection hint; checkout must always trust the atomic reservation result, never a cached app snapshot.

## Verify

```sh
go test -race ./...
```
