# Blinkut event contracts

The Docker deployment uses Redis Streams as its broker. Inventory and checkout state changes append their events in the same Redis Lua transaction as the state mutation, so each change and its event are atomic. The Redis stream ID is the global broker offset; `sequence` is increasing within the aggregate. `stock.changed` is versioned by `(store_id, sku)`, and catalog consumers only apply a version newer than their current projection. Consumers acknowledge after applying; abandoned pending messages are reclaimed after 15 seconds. `event_id` supports idempotent delivery.

Every record has these stream fields:

```json
{
  "event_id": "stock.changed-13-store-001:hot-01",
  "event_type": "stock.changed",
  "aggregate_id": "store-001:hot-01",
  "sequence": 13,
  "correlation_id": "correlation-from-the-originating-request",
  "data": {}
}
```

`GET /api/events` returns the newest 500 records in that envelope, with `stream_id` added as the broker offset.

## `stock.changed`

Emitted for every reserve, confirm, release, expiry, setup, and seed operation. `sequence` is the item's version.

```json
{
  "store_id": "store-001",
  "sku": "hot-01",
  "on_hand": 5,
  "reserved": 1,
  "available": 4,
  "version": 13
}
```

## `reservation.created`

Emitted atomically with a successful inventory hold. `sequence` is `1`.

```json
{
  "id": "reservation-id",
  "store_id": "store-001",
  "product_id": "hot-01",
  "qty": 1,
  "status": "pending",
  "expires_at": 1798200000000
}
```

`expires_at` is Unix epoch milliseconds in the event payload; the internal reservation API serializes it as RFC 3339.

## `reservation.confirmed`, `reservation.cancelled`, and `reservation.expired`

Emitted when a hold is consumed, compensated/released, or times out. `sequence` is `2`. The payload is:

```json
{"reservation_id":"reservation-id"}
```

## `order.created`

Emitted atomically with checkout idempotency state and the payment request. `sequence` is `1`. The payload is the API `Order` object with initial `PENDING_PAYMENT` status:

```json
{
  "id": "order-id",
  "reservation_id": "reservation-id",
  "payment_id": "payment-id",
  "status": "PENDING_PAYMENT",
  "created_at": "2026-12-26T07:00:00Z",
  "updated_at": "2026-12-26T07:00:00Z"
}
```

## `payment.requested`

Written to the dedicated `blinkut:payment-requests` stream in the same Lua transaction as `order.created`. The payment worker delays 0.5–3 seconds, signs the result, and randomly fails about 10% of attempts.

```json
{
  "order_id": "order-id",
  "payment_id": "payment-id",
  "reservation_id": "reservation-id"
}
```

## `order.confirmed` and `order.failed`

Emitted after successful inventory confirmation or payment/timeout compensation. `sequence` is `2`. `order.confirmed` carries the terminal `Order` object. `order.failed` carries a reason:

```json
{"reason":"payment failed"}
```

or

```json
{"reason":"reservation expired before payment confirmation"}
```

## `payment.webhook.processed`

Emitted after a signed provider result is applied; `sequence` is `3`.

```json
{"status":"paid"}
```

The status is normalized to lowercase. Duplicate callbacks do not repeat terminal transitions.

## Replay and delivery

Catalog rebuilds its read model from `blinkut:events` on startup. `POST /api/ops/replay` replays retained stock events into the version-guarded projection; it is available on the private catalog service network, not the public gateway. Redis persistence is configured with AOF and `appendfsync everysec`; the Compose deployment is a single Redis node, so production needs Redis HA/backups and broker retention/partition planning. Consumer groups use pending-entry recovery for interrupted deliveries. Notification writes an event-ID inbox marker before logging, so replayed deliveries are harmless.
