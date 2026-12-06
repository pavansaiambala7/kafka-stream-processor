# Event contracts

Every service in this repo, Go or Java, talks through these four Kafka topics.
All payloads are UTF-8 JSON with **snake_case** keys, and all timestamps are
RFC 3339 / ISO-8601 strings in UTC. Kafka message keys are shown in the table.

| Topic | Key | Payload | Written by | Read by |
|---|---|---|---|---|
| `order-events` | `order_id` | [order event](examples/order-event.json) | Go simulator, order-service | order-service, inventory-service, fraud-service, Go archiver |
| `inventory-events` | `order_id` | [inventory event](examples/inventory-event.json) | inventory-service | payment-service, order-service |
| `payment-events` | `order_id` | [payment event](examples/payment-event.json) | payment-service | inventory-service, order-service |
| `fraud-alerts` | `customer_id` | [fraud alert](examples/fraud-alert.json) | fraud-service | payment-service |

Keying by `order_id` keeps every event of one order in one partition, so they
are read in order.

## Field rules

- `event_id` is unique per event (UUID). Consumers use it to drop duplicates,
  because Kafka delivers at least once.
- `order_id` is stable for the whole life of an order.
- `order_status` is one of `pending`, `confirmed`, `cancelled`. A new order is
  always `pending`; only order-service moves it to `confirmed` or `cancelled`.
- `reason` is empty unless something was rejected.
- inventory `type`: `STOCK_RESERVED`, `STOCK_REJECTED`, `STOCK_RELEASED`.
- payment `type`: `PAYMENT_COMPLETED`, `PAYMENT_FAILED`.
- fraud `rule`: `ORDER_VELOCITY` (too many orders per minute) or
  `AMOUNT_VELOCITY` (too much money per minute).

## Trace context

Every message carries a W3C `traceparent` header, so one order can be followed
across Go and Java services in Jaeger.

## Keeping Go and Java in step

The files in [`examples/`](examples) are the contract. The Go tests
(`schema_test.go`) and the Java tests (`services/common`) both parse them and
check that what they write back has exactly the same keys. If you change a
field, change the example, and both test suites tell you what broke.
