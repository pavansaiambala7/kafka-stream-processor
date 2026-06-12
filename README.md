# Kafka Stream Processor 🚀

A real-time data pipeline built in **Go** that streams order events through **Apache Kafka** and stores them in **PostgreSQL** — demonstrating the core concepts behind data ingestion platforms like [OLake](https://github.com/datazip-inc/olake).

## Architecture

```
┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│   Producer   │────▶│    Kafka     │────▶│   Consumer   │
│  (Go app)    │     │   Broker     │     │  (Go app)    │
│              │     │              │     │              │
│ Generates    │     │ Stores and   │     │ Reads events │
│ fake order   │     │ queues the   │     │ and inserts  │
│ events       │     │ events       │     │ into DB      │
└──────────────┘     └──────────────┘     └──────┬───────┘
                                                  │
                                           ┌──────▼───────┐
                                           │  PostgreSQL   │
                                           │  (Database)   │
                                           │               │
                                           │ Stores events │
                                           │ for analytics │
                                           └───────────────┘
```

## Features

- **Kafka Producer**: Generates realistic fake order events (customers, items, cities, prices)
- **Kafka Consumer**: Reads events in real-time using consumer groups
- **PostgreSQL Storage**: Stores events with proper schema and indexing
- **Deduplication**: Handles duplicate messages using `ON CONFLICT` (exactly-once semantics)
- **Graceful Shutdown**: Clean resource cleanup on Ctrl+C (using Go context)
- **Analytics**: City-wise order summary with revenue calculations
- **Monitoring**: Real-time throughput metrics and event counters
- **Docker Compose**: One-command infrastructure setup (Kafka + Zookeeper + PostgreSQL)

## Tech Stack

| Technology | Purpose |
|---|---|
| **Go 1.26** | Application language (chosen for performance and concurrency) |
| **Apache Kafka** | Message broker for event streaming |
| **PostgreSQL 16** | Relational database for event storage |
| **Docker Compose** | Infrastructure orchestration |
| **segmentio/kafka-go** | Kafka client library for Go |
| **lib/pq** | PostgreSQL driver for Go |

## Prerequisites

- [Go 1.21+](https://go.dev/dl/)
- [Docker Desktop](https://www.docker.com/products/docker-desktop/)

## Quick Start

### 1. Clone the repository
```bash
git clone https://github.com/pavansaiambala7/kafka-stream-processor.git
cd kafka-stream-processor
```

### 2. Start infrastructure
```bash
docker compose up -d
```
This starts Kafka, Zookeeper, and PostgreSQL.

### 3. Install Go dependencies
```bash
go mod tidy
```

### 4. Start the Producer (Terminal 1)
```bash
go run . -mode=producer
```
You'll see events being generated and sent to Kafka:
```
📤 Sent 10 events (latest: ORD-00009 - Rahul Sharma ordered Biryani in Bangalore)
📤 Sent 20 events (latest: ORD-00019 - Priya Patel ordered Masala Dosa in Mumbai)
```

### 5. Start the Consumer (Terminal 2)
```bash
go run . -mode=consumer
```
You'll see events being processed and stored in PostgreSQL:
```
📥 Processed: 10 events | Errors: 0 | Rate: 2.0 events/sec | Total in DB: 10
```

### 6. Stop with Ctrl+C
The consumer prints a final analytics summary:
```
📊 CONSUMER SUMMARY
═══════════════════════════════════════════
   Total processed : 50 events
   Avg throughput  : 2.0 events/sec

📍 City-wise Order Summary:
   City          | Orders | Revenue (₹)
   --------------|--------|------------
   Bangalore     |     12 |  ₹   4,299.00
   Mumbai        |      9 |  ₹   3,150.00
   Delhi         |      8 |  ₹   2,890.00
```

## Project Structure

```
kafka-stream-processor/
├── docker-compose.yml   # Kafka + Zookeeper + PostgreSQL setup
├── init.sql             # Database schema (auto-runs on first start)
├── go.mod               # Go module and dependencies
├── main.go              # Entry point — CLI flag parsing & graceful shutdown
├── models.go            # Data structures (OrderEvent struct & sample data)
├── producer.go          # Kafka producer — generates and sends events
├── consumer.go          # Kafka consumer — reads events, stores in PostgreSQL
├── database.go          # PostgreSQL connection, queries & deduplication
└── README.md            # This file
```

## Key Concepts Demonstrated

| Concept | Where | Description |
|---|---|---|
| **Event Streaming** | producer.go, consumer.go | Real-time data flow through Kafka |
| **Consumer Groups** | consumer.go | Scalable message processing with automatic partition assignment |
| **Deduplication** | database.go | `ON CONFLICT DO NOTHING` prevents duplicate records |
| **Graceful Shutdown** | main.go | Context-based cancellation on SIGINT/SIGTERM |
| **Connection Pooling** | database.go | Efficient database connection management |
| **Serialization** | producer.go, consumer.go | JSON marshaling/unmarshaling of Go structs |

## How This Relates to OLake

This project implements a simplified version of what [OLake](https://github.com/datazip-inc/olake) does:

| This Project | OLake |
|---|---|
| Fake order events | Real database CDC events |
| Single Kafka topic | Multiple source connectors |
| PostgreSQL destination | Apache Iceberg destination |
| Simple JSON serialization | Apache Arrow columnar format |
| Single consumer | Distributed workers with state management |

## License

MIT
