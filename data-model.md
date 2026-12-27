# Blinkut Data Model

The distributed deployment stores operational state in Redis. This model describes the logical entities and their Redis representations; it is not a relational database schema.

```mermaid
erDiagram
    STORE_PRODUCT {
        string store_id PK
        string product_id PK
        int on_hand
        int reserved
        int available
        uint64 version
    }

    RESERVATION {
        string id PK
        string store_id FK
        string product_id FK
        int qty
        string status
        int64 expires_at
    }

    ORDER {
        string id PK
        string reservation_id FK
        string payment_id
        string status
        datetime created_at
        datetime updated_at
    }

    PAYMENT_REQUEST {
        string stream_id PK
        string order_id FK
        string payment_id
        string reservation_id
    }

    CATALOG_PROJECTION {
        string store_id PK
        string product_id PK
        int on_hand
        int reserved
        int available
        uint64 version
    }

    USER_TOKEN {
        string token PK
        string user_id
    }

    DOMAIN_EVENT {
        string stream_id PK
        string event_id
        string event_type
        string aggregate_id
        uint64 sequence
        string correlation_id
        json data
    }

    STORE_PRODUCT ||--o{ RESERVATION : reserves
    RESERVATION ||--o| ORDER : checked_out_as
    ORDER ||--o| PAYMENT_REQUEST : requests
    STORE_PRODUCT ||--|| CATALOG_PROJECTION : projected_as
```

`DOMAIN_EVENT.aggregate_id` is polymorphic: stock events identify a store-product aggregate, while order events identify an order. The Mermaid relationships describe logical references, not Redis-enforced foreign keys.

## Redis representation

| Entity or mapping | Redis representation |
|---|---|
| Store-product inventory | Hash `blinkut:stock:<hex(store_id)>:<hex(sku)>` with `on_hand`, `reserved`, `available`, and `version` |
| Reservations | Hash `blinkut:reservations`, keyed by reservation ID; expiry deadlines in sorted set `blinkut:reservation-expiry` |
| Reservation idempotency | `blinkut:reserve-idempotency:<hex(idempotency-key)>` |
| Orders | Hash `blinkut:orders`, keyed by order ID |
| Order lookup mappings | Hashes `blinkut:orders-by-reservation` and `blinkut:payment-to-order` |
| Checkout idempotency | `blinkut:checkout-idempotency:<hex(idempotency-key)>` |
| Catalog projection | Product hashes under `blinkut:catalog:product:<hex(store_id)>:<hex(sku)>`; store membership sets under `blinkut:catalog:store:<store_id>` |
| Evaluation credentials | Hash `blinkut:users`, mapping bearer token to user ID |
| Outbox/event stream | Redis Stream `blinkut:events` |
| Payment requests | Redis Stream `blinkut:payment-requests` |

Idempotency keys are hashed before they are used in Redis key names. State changes and their corresponding outbox events are appended atomically by Redis Lua scripts.

## State invariants

- For each store-product, `0 <= reserved <= on_hand` and `available = on_hand - reserved`.
- A reservation holds one product and quantity for a store. Only a pending reservation can be confirmed, released, or expired; its TTL is stored as Unix epoch milliseconds.
- An order references its reservation and payment ID. Its lifecycle is `PENDING_PAYMENT` to `CONFIRMED` or `FAILED`.
- Catalog rows are an eventually consistent projection. Consumers use event IDs and stock versions to make retries safe and prevent older events from regressing the projection.
- Payment request and domain event payload schemas are documented in [`events.md`](events.md).
