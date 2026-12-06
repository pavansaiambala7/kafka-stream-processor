// producer.go
// This file contains the Kafka PRODUCER - the part that SENDS messages to Kafka.
//
// It plays the role of the customer-facing app: it simulates new orders and
// publishes them as "pending" events on the "order-events" topic. From there
// the Spring Boot saga (inventory → payment → order) takes over, and the
// Kafka Streams fraud detector watches for suspicious bursts.
//
// WHAT YOU'LL LEARN:
// - How to connect to Kafka and send messages
// - How to serialize (convert) Go structs to JSON
// - How to propagate a trace through Kafka headers (OpenTelemetry)
// - How to handle graceful shutdown with context

package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	mrand "math/rand/v2"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// StartProducer generates fake order events and sends them to Kafka
// It runs until the context is cancelled (e.g., when you press Ctrl+C)
func StartProducer(ctx context.Context, cfg Config) error {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(cfg.KafkaBrokers...),
		Topic:        cfg.Topic,
		Balancer:     &kafka.Hash{},         // Same key (order_id) → same partition → events of one order stay in order
		BatchTimeout: 10 * time.Millisecond, // Send batch every 10ms for low latency
		RequiredAcks: kafka.RequireAll,      // Wait for all replicas to confirm (safety!)
	}
	defer writer.Close()

	log.Printf("📤 Producer started! Sending events to Kafka topic '%s'...", cfg.Topic)
	log.Println("   Press Ctrl+C to stop")

	eventCount := 0
	for {
		// Every FraudBurstEvery orders, one customer places many orders in a
		// few seconds. This is what the fraud detector should catch.
		batch := []OrderEvent{generateFakeEvent(randomCustomer())}
		if cfg.FraudBurstEvery > 0 && eventCount > 0 && eventCount%cfg.FraudBurstEvery == 0 {
			batch = generateBurst(randomCustomer(), cfg.FraudBurstSize)
			log.Printf("🚨 Simulating a burst of %d orders from %s", len(batch), batch[0].CustomerID)
		}

		for _, event := range batch {
			if err := publish(ctx, writer, cfg.Topic, event); err != nil {
				if ctx.Err() != nil {
					log.Printf("📤 Producer stopped. Total events sent: %d\n", eventCount)
					return nil
				}
				log.Printf("❌ Failed to send event: %v\n", err)
				sleep(ctx, time.Second)
				continue
			}
			eventCount++
			if eventCount%10 == 0 {
				log.Printf("📤 Sent %d events (latest: %s - %s ordered %s in %s)\n",
					eventCount, event.OrderID, event.CustomerName, event.Item, event.City)
			}
		}

		if !sleep(ctx, cfg.ProducerInterval) {
			log.Printf("📤 Producer stopped. Total events sent: %d\n", eventCount)
			return nil
		}
	}
}

// publish sends one event inside its own trace span. The span's context is
// written into the Kafka headers so downstream services join the same trace.
func publish(ctx context.Context, writer *kafka.Writer, topic string, event OrderEvent) error {
	ctx, span := otel.Tracer(tracerName).Start(ctx, topic+" publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", topic),
			attribute.String("order.id", event.OrderID),
			attribute.String("customer.id", event.CustomerID),
		))
	defer span.End()

	jsonBytes, err := json.Marshal(event)
	if err != nil {
		span.RecordError(err)
		return fmt.Errorf("marshal event: %w", err)
	}

	msg := kafka.Message{
		Key:   []byte(event.OrderID), // Key decides the partition: all events of one order go together
		Value: jsonBytes,
	}
	otel.GetTextMapPropagator().Inject(ctx, headerCarrier{&msg})

	if err := writer.WriteMessages(ctx, msg); err != nil {
		span.RecordError(err)
		return err
	}
	return nil
}

// generateFakeEvent creates a random new (pending) order for a customer.
func generateFakeEvent(customer Customer) OrderEvent {
	item := SampleItems[mrand.IntN(len(SampleItems))]
	quantity := mrand.IntN(5) + 1 // 1 to 5 items
	now := time.Now().UTC()

	return OrderEvent{
		EventID:      newUUID(),
		OrderID:      newOrderID(now),
		CustomerID:   customer.ID,
		CustomerName: customer.Name,
		Item:         item.Name,
		Quantity:     quantity,
		Price:        item.Price,
		TotalAmount:  item.Price * float64(quantity),
		OrderStatus:  StatusPending,
		City:         SampleCities[mrand.IntN(len(SampleCities))],
		Source:       "go-simulator",
		CreatedAt:    now,
	}
}

// generateBurst creates n orders from the same customer.
func generateBurst(customer Customer, n int) []OrderEvent {
	events := make([]OrderEvent, n)
	for i := range events {
		events[i] = generateFakeEvent(customer)
	}
	return events
}

func randomCustomer() Customer {
	return SampleCustomers[mrand.IntN(len(SampleCustomers))]
}

// newOrderID returns an ID like "ORD-20261206-7c1e9a2b". The random suffix
// means IDs never repeat across producer restarts (the old counter-based IDs
// restarted at ORD-00000, so the database silently dropped new orders).
func newOrderID(t time.Time) string {
	return fmt.Sprintf("ORD-%s-%s", t.Format("20060102"), randomHex(4))
}

// newUUID returns a random (version 4) UUID.
func newUUID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	h := hex.EncodeToString(b)
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// sleep waits for d, or returns false early if the context is cancelled.
func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
