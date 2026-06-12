// consumer.go
// This file contains the Kafka CONSUMER - the part that READS messages from Kafka
// and stores them in PostgreSQL.
//
// This is the CORE of a data pipeline:
//   Kafka (raw events) → Consumer (process) → PostgreSQL (stored data)
//
// This is essentially what OLake does, but OLake writes to Apache Iceberg
// instead of PostgreSQL, and handles many more edge cases at scale.
//
// WHAT YOU'LL LEARN:
// - How to read messages from Kafka using consumer groups
// - How to deserialize JSON back into Go structs
// - How to handle errors gracefully without crashing
// - What "at-least-once delivery" means

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// StartConsumer reads events from Kafka and stores them in PostgreSQL
// It uses a "consumer group" which allows multiple consumers to share the work
func StartConsumer(ctx context.Context) error {
	// ── Step 1: Connect to PostgreSQL ──────────────────────────────────
	db, err := NewDatabase("localhost", "5432", "olake_user", "olake_pass", "stream_db")
	if err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}
	defer db.Close()  // Close DB connection when consumer stops

	// ── Step 2: Create Kafka Reader (Consumer) ────────────────────────
	// A "consumer group" allows multiple instances of this consumer to
	// work together. Kafka automatically divides the work (partitions)
	// among all consumers in the same group.
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{"localhost:9092"},  // Kafka broker addresses
		Topic:          "order-events",               // Topic to read from
		GroupID:        "order-processor-group",       // Consumer group name
		MinBytes:       1,                            // Read as soon as 1 byte is available
		MaxBytes:       10e6,                         // Max 10MB per batch
		CommitInterval: time.Second,                  // Commit offset every second
		StartOffset:    kafka.FirstOffset,             // Start from the beginning if no offset exists
	})
	defer reader.Close()

	log.Println("📥 Consumer started! Reading from Kafka topic 'order-events'...")
	log.Println("   Press Ctrl+C to stop")

	// ── Step 3: Main processing loop ──────────────────────────────────
	processedCount := 0
	errorCount := 0
	startTime := time.Now()

	for {
		// Check if context is cancelled (Ctrl+C pressed)
		if ctx.Err() != nil {
			break
		}

		// Read a message from Kafka
		// This BLOCKS (waits) until a new message is available
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break  // Context cancelled, exit cleanly
			}
			log.Printf("❌ Error reading from Kafka: %v\n", err)
			errorCount++
			time.Sleep(time.Second)  // Wait before retrying
			continue
		}

		// ── Step 4: Deserialize the JSON message ──────────────────────
		// Convert the raw bytes back into our OrderEvent struct
		var event OrderEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			log.Printf("❌ Failed to parse message: %v (raw: %s)\n", err, string(msg.Value))
			errorCount++
			continue
		}

		// ── Step 5: Store in PostgreSQL ───────────────────────────────
		if err := db.InsertEvent(event); err != nil {
			log.Printf("❌ Failed to store event %s: %v\n", event.EventID, err)
			errorCount++
			continue
		}

		processedCount++

		// Print progress every 10 events with stats
		if processedCount%10 == 0 {
			elapsed := time.Since(startTime).Seconds()
			rate := float64(processedCount) / elapsed

			// Also get the total count from the database
			totalInDB, _ := db.GetEventCount()

			log.Printf("📥 Processed: %d events | Errors: %d | Rate: %.1f events/sec | Total in DB: %d",
				processedCount, errorCount, rate, totalInDB)
		}
	}

	// ── Step 6: Print final summary ──────────────────────────────────
	elapsed := time.Since(startTime).Seconds()
	log.Println("\n" + "═══════════════════════════════════════════")
	log.Println("📊 CONSUMER SUMMARY")
	log.Println("═══════════════════════════════════════════")
	log.Printf("   Total processed : %d events\n", processedCount)
	log.Printf("   Total errors    : %d\n", errorCount)
	log.Printf("   Duration        : %.1f seconds\n", elapsed)
	if elapsed > 0 {
		log.Printf("   Avg throughput  : %.1f events/sec\n", float64(processedCount)/elapsed)
	}

	// Print city-wise summary from database
	summaries, err := db.GetCitySummary()
	if err == nil && len(summaries) > 0 {
		log.Println("\n📍 City-wise Order Summary:")
		log.Println("   City          | Orders | Revenue (₹)")
		log.Println("   --------------|--------|------------")
		for _, s := range summaries {
			log.Printf("   %-14s | %6d | ₹%10.2f\n", s.City, s.OrderCount, s.TotalRevenue)
		}
	}
	log.Println("═══════════════════════════════════════════")

	return nil
}
