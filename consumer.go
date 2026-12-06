// consumer.go
// This file contains the Kafka CONSUMER - the part that READS messages from Kafka
// and stores them in PostgreSQL.
//
// It archives every event on "order-events" (new orders from the Go simulator
// and order-service, plus the confirmed/cancelled updates the saga produces)
// into the order_events table, which gives a full audit log for analytics.
//
//   Kafka (raw events) → Consumer (process) → PostgreSQL (stored data)
//
// WHAT YOU'LL LEARN:
// - How to read messages from Kafka using consumer groups
// - How to commit offsets only AFTER the work is done (at-least-once delivery)
// - How to deserialize JSON back into Go structs
// - How to continue a distributed trace from Kafka headers

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// StartConsumer reads events from Kafka and stores them in PostgreSQL
// It uses a "consumer group" which allows multiple consumers to share the work
func StartConsumer(ctx context.Context, cfg Config) error {
	// ── Step 1: Connect to PostgreSQL ──────────────────────────────────
	db, err := NewDatabase(cfg.PostgresHost, cfg.PostgresPort, cfg.PostgresUser, cfg.PostgresPassword, cfg.PostgresDB)
	if err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}
	defer db.Close()

	// ── Step 2: Create Kafka Reader (Consumer) ────────────────────────
	// No CommitInterval: we commit offsets ourselves, after the insert worked.
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     cfg.KafkaBrokers,
		Topic:       cfg.Topic,
		GroupID:     cfg.GroupID,
		MinBytes:    1,
		MaxBytes:    10e6,
		StartOffset: kafka.FirstOffset, // Start from the beginning if no offset exists
	})
	defer reader.Close()

	log.Printf("📥 Consumer started! Reading from Kafka topic '%s'...", cfg.Topic)
	log.Println("   Press Ctrl+C to stop")

	// ── Step 3: Main processing loop ──────────────────────────────────
	processedCount := 0
	errorCount := 0
	startTime := time.Now()

	for ctx.Err() == nil {
		// FetchMessage (unlike ReadMessage) does NOT commit the offset.
		// If we crash before CommitMessages, Kafka gives us the message again.
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			log.Printf("❌ Error reading from Kafka: %v\n", err)
			errorCount++
			sleep(ctx, time.Second)
			continue
		}

		stored, err := handleMessage(ctx, db, msg)
		if err != nil {
			// Only happens when ctx was cancelled mid-retry: don't commit,
			// the message is read again on the next start.
			break
		}
		if stored {
			processedCount++
		} else {
			errorCount++
		}

		if err := reader.CommitMessages(ctx, msg); err != nil && ctx.Err() == nil {
			log.Printf("❌ Failed to commit offset: %v\n", err)
		}

		if processedCount > 0 && processedCount%10 == 0 && stored {
			elapsed := time.Since(startTime).Seconds()
			totalInDB, _ := db.GetEventCount()
			log.Printf("📥 Processed: %d events | Errors: %d | Rate: %.1f events/sec | Total in DB: %d",
				processedCount, errorCount, float64(processedCount)/elapsed, totalInDB)
		}
	}

	printSummary(db, processedCount, errorCount, time.Since(startTime))
	return nil
}

// handleMessage stores one Kafka message. It returns stored=false for a
// message that can never be stored (bad JSON), so the caller skips it.
// Database errors are retried with backoff until they succeed or ctx ends,
// because skipping them would lose data.
func handleMessage(ctx context.Context, db *Database, msg kafka.Message) (stored bool, err error) {
	// Continue the trace that the producer started (Go or Java).
	ctx = otel.GetTextMapPropagator().Extract(ctx, headerCarrier{&msg})
	ctx, span := otel.Tracer(tracerName).Start(ctx, msg.Topic+" process",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", msg.Topic),
			attribute.Int("messaging.kafka.partition", msg.Partition),
			attribute.Int64("messaging.kafka.offset", msg.Offset),
		))
	defer span.End()

	var event OrderEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		log.Printf("❌ Skipping message that is not valid JSON: %v (raw: %s)\n", err, string(msg.Value))
		span.SetStatus(codes.Error, "invalid JSON")
		return false, nil
	}
	span.SetAttributes(attribute.String("order.id", event.OrderID), attribute.String("order.status", event.OrderStatus))

	backoff := 500 * time.Millisecond
	for {
		err := db.InsertEvent(ctx, event)
		if err == nil {
			return true, nil
		}
		span.RecordError(err)
		log.Printf("❌ Failed to store event %s, retrying in %s: %v\n", event.EventID, backoff, err)
		if !sleep(ctx, backoff) {
			return false, ctx.Err()
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

func printSummary(db *Database, processedCount, errorCount int, elapsed time.Duration) {
	secs := elapsed.Seconds()
	log.Println("\n" + "═══════════════════════════════════════════")
	log.Println("📊 CONSUMER SUMMARY")
	log.Println("═══════════════════════════════════════════")
	log.Printf("   Total processed : %d events\n", processedCount)
	log.Printf("   Total errors    : %d\n", errorCount)
	log.Printf("   Duration        : %.1f seconds\n", secs)
	if secs > 0 {
		log.Printf("   Avg throughput  : %.1f events/sec\n", float64(processedCount)/secs)
	}

	summaries, err := db.GetCitySummary()
	if err == nil && len(summaries) > 0 {
		log.Println("\n📍 City-wise Confirmed Order Summary:")
		log.Println("   City          | Orders | Revenue (₹)")
		log.Println("   --------------|--------|------------")
		for _, s := range summaries {
			log.Printf("   %-14s | %6d | ₹%10.2f\n", s.City, s.OrderCount, s.TotalRevenue)
		}
	}
	log.Println("═══════════════════════════════════════════")
}
