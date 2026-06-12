// producer.go
// This file contains the Kafka PRODUCER - the part that SENDS messages to Kafka.
//
// Think of it like a restaurant order system:
// - Every time someone places an order, the producer sends that event to Kafka
// - In this demo, we generate FAKE orders to simulate real traffic
//
// WHAT YOU'LL LEARN:
// - How to connect to Kafka and send messages
// - How to serialize (convert) Go structs to JSON
// - How to use goroutines for concurrent operations
// - How to handle graceful shutdown with context

package main

import (
	"context"
	"encoding/json"  // For converting structs to JSON
	"fmt"
	"log"
	"math/rand"      // For generating random data
	"time"

	"github.com/segmentio/kafka-go"  // Kafka client library for Go
)

// StartProducer generates fake order events and sends them to Kafka
// It runs until the context is cancelled (e.g., when you press Ctrl+C)
func StartProducer(ctx context.Context) error {
	// Create a Kafka writer (producer)
	// This establishes a connection to the Kafka broker
	writer := &kafka.Writer{
		Addr:         kafka.TCP("localhost:9092"),  // Kafka broker address
		Topic:        "order-events",                // Topic name (like a "channel")
		Balancer:     &kafka.LeastBytes{},           // Distributes messages evenly across partitions
		BatchTimeout: 10 * time.Millisecond,         // Send batch every 10ms for low latency
		RequiredAcks: kafka.RequireAll,               // Wait for all replicas to confirm (safety!)
	}
	defer writer.Close()  // Clean up when function exits

	log.Println("📤 Producer started! Sending events to Kafka topic 'order-events'...")
	log.Println("   Press Ctrl+C to stop")

	// Counter to generate unique event IDs
	eventCount := 0

	// Main loop: generate and send events every 500ms
	for {
		select {
		case <-ctx.Done():
			// Context cancelled (Ctrl+C pressed) - shut down gracefully
			log.Printf("📤 Producer stopped. Total events sent: %d\n", eventCount)
			return nil

		default:
			// Generate a fake order event
			event := generateFakeEvent(eventCount)
			eventCount++

			// Convert the Go struct to JSON bytes
			// This is called "serialization" - turning structured data into a byte stream
			jsonBytes, err := json.Marshal(event)
			if err != nil {
				log.Printf("❌ Failed to marshal event: %v\n", err)
				continue  // Skip this event, try the next one
			}

			// Send the message to Kafka
			err = writer.WriteMessages(ctx, kafka.Message{
				Key:   []byte(event.EventID),  // Key determines which partition gets the message
				Value: jsonBytes,              // The actual event data as JSON
			})

			if err != nil {
				// Don't crash on error - just log and retry
				if ctx.Err() != nil {
					return nil  // Context was cancelled, exit cleanly
				}
				log.Printf("❌ Failed to send event: %v\n", err)
				time.Sleep(1 * time.Second)  // Wait before retrying
				continue
			}

			// Print progress every 10 events
			if eventCount%10 == 0 {
				log.Printf("📤 Sent %d events (latest: %s - %s ordered %s in %s)\n",
					eventCount, event.EventID, event.CustomerName, event.Item, event.City)
			}

			// Wait 500ms between events (2 events per second)
			// In production, this would be much faster!
			time.Sleep(500 * time.Millisecond)
		}
	}
}

// generateFakeEvent creates a random order event
// This simulates real-world data that would come from an application
func generateFakeEvent(counter int) OrderEvent {
	// Pick random customer, item, city, and status
	customer := SampleCustomers[rand.Intn(len(SampleCustomers))]
	item := SampleItems[rand.Intn(len(SampleItems))]
	city := SampleCities[rand.Intn(len(SampleCities))]
	status := SampleStatuses[rand.Intn(len(SampleStatuses))]
	quantity := rand.Intn(5) + 1  // 1 to 5 items

	return OrderEvent{
		EventID:      fmt.Sprintf("ORD-%05d", counter),  // e.g., "ORD-00042"
		CustomerName: customer,
		Item:         item.Name,
		Quantity:     quantity,
		Price:        item.Price,
		TotalAmount:  item.Price * float64(quantity),
		OrderStatus:  status,
		City:         city,
		CreatedAt:    time.Now().UTC(),
	}
}
