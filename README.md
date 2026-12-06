# Kafka Stream Processor 🚀

An event-driven order platform where **Go** and **Spring Boot** services share
**Apache Kafka**. It solves three problems every real order system runs into:

1. **Keeping data consistent across services without a distributed transaction**:
   a choreographed **saga** across order, inventory and payment, with a
   compensating action that puts stock back when a payment fails.
2. **Catching fraud while it happens**: a **Kafka Streams** app counts each
   customer's orders and spend per minute and blocks the customer the moment a
   limit is crossed.
3. **Seeing one request across many services**: **OpenTelemetry** tracing
   carried in Kafka headers, so a single trace in **Jaeger** follows an order
   from the Go producer through every Java service and back to the Go consumer.

It also handles the failure cases that simple demos skip: no lost or duplicated
events when a service or database restarts (transactional outbox, idempotent
consumers, commit-after-write), retries with backoff, and dead-letter topics.

## Architecture

```mermaid
flowchart LR
    subgraph Go
        SIM["go-producer<br/>order simulator"]
        ARC["go-consumer<br/>order archiver"]
    end

    subgraph Kafka
        OE[(order-events)]
        IE[(inventory-events)]
        PE[(payment-events)]
        FA[(fraud-alerts)]
    end

    subgraph "Spring Boot"
        OS["order-service<br/>:8081"]
        IS["inventory-service<br/>:8082"]
        PS["payment-service<br/>:8083"]
        FS["fraud-service<br/>Kafka Streams :8084"]
    end

    USER((REST client)) -->|POST /orders| OS
    SIM -->|new order, pending| OE
    OS -->|pending / confirmed / cancelled| OE

    OE --> IS
    OE --> OS
    OE --> FS
    OE --> ARC

    IS -->|reserved / rejected / released| IE
    IE --> PS
    IE --> OS

    PS -->|completed / failed| PE
    PE --> OS
    PE --> IS

    FS -->|customer over the limit| FA
    FA --> PS

    ARC --> SDB[("Postgres stream_db<br/>order_events audit log")]
    OS --- ODB[(orders_db)]
    IS --- IDB[(inventory_db)]
    PS --- PDB[(payments_db)]

    ALL["every service"] -.->|OTLP traces| JAE["Jaeger :16686"]
```

| Component | Language | What it does |
|---|---|---|
| **go-producer** | Go | Simulates customers placing orders (`pending`) on `order-events`. Every 100 orders, one customer fires a burst of 15 to trigger fraud detection. |
| **go-consumer** | Go | Archives every event on `order-events` (new orders and their final status) into Postgres `stream_db.order_events` for analytics. |
| **order-service** | Spring Boot | Owns orders. REST API to place and look up orders. Moves each order to `confirmed` or `cancelled` from saga events. |
| **inventory-service** | Spring Boot | Reserves stock for new orders; releases it when payment fails (the compensation). |
| **payment-service** | Spring Boot | Charges for reserved orders. Declines customers flagged by fraud detection, orders over the card limit, and a small random share ("bank declined"). |
| **fraud-service** | Spring Boot + Kafka Streams | 1-minute windows per customer: more than 12 orders or ₹10,000 raises a `fraud-alert`. |
| **Jaeger** | | Collects traces from all six services. UI at http://localhost:16686 |

Each Spring service has **its own database** and only talks to the others
through Kafka. The event formats are in [`schema/`](schema/README.md), and both
the Go and Java test suites check against the same example files, so the two
languages can't drift apart.

## How an order flows (the saga)

```mermaid
sequenceDiagram
    autonumber
    participant P as Go producer / REST
    participant O as order-service
    participant I as inventory-service
    participant Pay as payment-service
    participant F as fraud-service

    P->>O: order-events: pending
    P->>I: order-events: pending
    P->>F: order-events: pending (counted per customer per minute)
    alt not enough stock
        I->>O: inventory-events: STOCK_REJECTED
        O->>O: cancelled ("out of stock")
    else stock reserved
        I->>Pay: inventory-events: STOCK_RESERVED
        alt payment ok
            Pay->>O: payment-events: PAYMENT_COMPLETED
            Pay->>I: payment-events: PAYMENT_COMPLETED (reservation final)
            O->>O: confirmed
        else payment failed (fraud flag, card limit, bank)
            Pay->>I: payment-events: PAYMENT_FAILED
            I->>I: compensate: put stock back
            Note over I: publishes STOCK_RELEASED (audit)
            Pay->>O: payment-events: PAYMENT_FAILED
            O->>O: cancelled (with reason)
        end
    end
    O->>O: order-events: confirmed / cancelled (archived by go-consumer)
    F-->>Pay: fraud-alerts: customer over the limit, decline for 10 minutes
```

This is **choreography**: no service tells another what to do. Each one reacts
to events and publishes its own. There is no central coordinator to fail.

## The production problems, and where they are solved

| Problem | Solution | Where |
|---|---|---|
| A service saves to its DB but crashes before sending the Kafka event (or the other way round) | **Transactional outbox**: the event is written in the same DB transaction as the change; a relay sends it afterwards and only marks it sent once Kafka has acknowledged it. `FOR UPDATE SKIP LOCKED` lets several instances relay safely. | `services/common/.../outbox` |
| Kafka delivers a message twice (rebalance, retry, restart) | **Idempotent consumer**: each `event_id` is recorded in `processed_events` in the same transaction as the work; duplicates are skipped. | `services/common/.../inbox` |
| Two orders race for the last unit of stock | One atomic `UPDATE ... WHERE available >= qty`; no locks held across calls. | `StockRepository.tryReserve` |
| A step fails after earlier steps succeeded | **Compensating event**: payment failure makes inventory put the stock back. | `InventoryService.release` |
| An event arrives before the one it depends on, or the DB is briefly down | Retry with exponential backoff (0.5s → ~30s), then a **dead-letter topic** `<topic>-dlt` so one bad message can't block a partition. | `KafkaErrorHandlingConfig` |
| Go consumer lost events when an insert failed | Offsets are committed **only after** the insert succeeds; DB errors are retried, not skipped. | `consumer.go` |
| Go order IDs restarted at `ORD-00000` on every run, so the DB silently dropped new orders | Random UUID `event_id` and unique `order_id`s. | `producer.go` |
| Events of one order processed out of order | Every topic is keyed by `order_id`, so one order's events stay in one partition. | all producers |
| Fraud alert must be fast and must not repeat | Windowed aggregation emits the alert on the update that crosses the limit (no waiting for the window to close), and once per window. Exactly-once processing. | `FraudTopology` |
| "Where did this order get stuck?" | W3C `traceparent` header on every Kafka message, continued by Go and Java, including through the outbox and Kafka Streams. | `tracing.go`, `Outbox`, `TracingProcessor` |

We tested these on the full stack: stopping Postgres for 15 seconds mid-run
left no order stuck in `pending`, nothing in a dead-letter topic, and the Go
archiver caught up on its own.

## Tech stack

| Technology | Purpose |
|---|---|
| **Go 1.26**, segmentio/kafka-go, lib/pq | Order simulator and archiver |
| **Java 21, Spring Boot 4.2**, Spring Kafka, Spring Data JPA, Flyway | Saga services |
| **Kafka Streams 4.4** | Windowed fraud detection with a RocksDB state store |
| **Apache Kafka** (Confluent 7.5) | Event backbone |
| **PostgreSQL 16** | One database per service plus the analytics archive |
| **OpenTelemetry** (Go SDK, Micrometer Tracing bridge) + **Jaeger 2** | Distributed tracing |
| **Docker Compose**, GitHub Actions | Run everything locally; CI for Go and Java |

## Quick start

Prerequisites: [Docker Desktop](https://www.docker.com/products/docker-desktop/).
For running outside Docker: [Go 1.26+](https://go.dev/dl/) and Java 21 with Maven.

```bash
git clone https://github.com/pavansaiambala7/kafka-stream-processor.git
cd kafka-stream-processor
docker compose up -d --build
```

> If you ran an older version of this project, reset the database volume first
> so the new tables are created: `docker compose down -v`.

The first build downloads Maven and Go dependencies and takes a few minutes.
Then everything runs on its own: the Go producer places an order every second.

### Watch it work

```bash
docker compose logs -f order-service payment-service inventory-service
```
```
inventory-service | Reserved 4 x Butter Chicken for ORD-20261206-f9b6e0e2
payment-service   | Payment for ORD-20261206-f9b6e0e2 PAYMENT_FAILED (card declined by bank)
inventory-service | Released 4 x Butter Chicken for ORD-20261206-f9b6e0e2 (card declined by bank)
order-service     | Order ORD-20261206-f9b6e0e2 cancelled (card declined by bank)
```

Within about two minutes the producer simulates a burst, and you'll see:
```
fraud-service   | Fraud alert for CUST-010: {"rule":"ORDER_VELOCITY","order_count":13, ...}
payment-service | Customer CUST-010 flagged until 17:32:34 (ORDER_VELOCITY: 13 orders, ₹9312 in 1 minute)
payment-service | Payment for ORD-20261206-cedca813 PAYMENT_FAILED (customer flagged by fraud detection)
```

### Place an order yourself

```bash
curl -X POST localhost:8081/orders -H 'content-type: application/json' -d '{
  "customer_id": "CUST-900", "customer_name": "Test User",
  "item": "Biryani", "quantity": 2, "price": 299, "city": "Pune"
}'
# → 202 Accepted, "status": "pending"

curl localhost:8081/orders/<order_id>     # a moment later: "confirmed" or "cancelled" with a reason
```

### Useful endpoints

| URL | Shows |
|---|---|
| http://localhost:16686 | **Jaeger**: pick `go-order-simulator` and open a trace |
| `GET localhost:8081/orders?status=cancelled` | Recent orders, optionally by status |
| `GET localhost:8082/inventory` | Stock levels (restocked every minute) |
| `GET localhost:8083/payments/{order_id}` | Payment result for an order |
| `GET localhost:8083/flagged-customers` | Customers currently blocked by fraud detection |
| `GET localhost:8084/activity/{customer_id}` | Live per-minute counts from the Kafka Streams state store |
| `GET localhost:808x/actuator/health` | Health of each Spring service |

### Analytics on the archive (Go consumer)

```bash
docker exec -it postgres psql -U olake_user -d stream_db -c \
  "SELECT order_status, count(*) FROM order_events GROUP BY 1;"
```
Stop the Go consumer with Ctrl+C (when run locally) to get its city-wise
summary of confirmed orders.

### Run the apps outside Docker

```bash
docker compose up -d kafka kafka-init postgres jaeger    # infrastructure only

go run . -mode=producer                                  # terminal 1
go run . -mode=consumer                                  # terminal 2

cd services && mvn -q install -DskipTests                # once
mvn -pl order-service spring-boot:run                    # one terminal per service
```
Defaults point at `localhost`. Every setting can be changed with environment
variables (`KAFKA_BROKERS`, `POSTGRES_HOST`, `PRODUCER_INTERVAL`, ... for Go,
see `config.go`; `KAFKA_BOOTSTRAP_SERVERS`, `POSTGRES_HOST`, ... for Java, see
`services/common/src/main/resources/shared-defaults.yml`).

## Tests

```bash
go test ./...                 # Go: shared schema, ID generation, trace headers
cd services && mvn verify     # Java: shared schema, fraud topology (TopologyTestDriver), payment rules
```
GitHub Actions runs both on every push and pull request.

## Project structure

```
kafka-stream-processor/
├── main.go, config.go           # Go entry point (-mode=producer|consumer), env config
├── producer.go                  # Order simulator → order-events
├── consumer.go, database.go     # order-events → Postgres archive (commit after insert)
├── models.go                    # OrderEvent struct (matches schema/)
├── tracing.go                   # OpenTelemetry setup, Kafka header propagation
├── schema_test.go               # Go side of the shared contract test
├── Dockerfile                   # Go image
├── init.sql                     # stream_db.order_events
├── schema/                      # Event contracts + example JSON used by Go and Java tests
├── services/                    # Spring Boot multi-module Maven project
│   ├── common/                  # Event records, outbox, idempotent consumer, error handling
│   ├── order-service/
│   ├── inventory-service/
│   ├── payment-service/
│   ├── fraud-service/           # Kafka Streams
│   └── Dockerfile               # One image per service (--build-arg SERVICE=...)
├── infra/postgres/              # Creates one database per service
├── docker-compose.yml           # Everything: Kafka, Postgres, Jaeger, Go and Java apps
└── .github/workflows/ci.yml
```

## Known limits

- Payment declines from the fraud flag depend on timing: orders in a burst that
  were already paid before the alert landed are not reversed. A real system
  would also refund those.
- `fraud-service` traces start at the alert it emits (Kafka Streams has no
  built-in tracing); the alert is still linked to the order that triggered it.
- Single Kafka broker with replication factor 1, for local use. Use 3 brokers
  and `replication.factor: 3` in production.
