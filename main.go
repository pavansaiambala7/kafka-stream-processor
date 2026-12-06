// main.go
// This is the ENTRY POINT of the application - where Go starts running.
//
// Usage:
//   go run . -mode=producer    → Start sending fake order events to Kafka
//   go run . -mode=consumer    → Start reading events from Kafka and storing in PostgreSQL
//
// WHAT YOU'LL LEARN:
// - How Go programs start (the main function)
// - How to parse command-line arguments (flags)
// - How to handle graceful shutdown (catching Ctrl+C)
// - How to use Go's context package for cancellation

package main

import (
	"context"
	"flag" // For parsing command-line arguments
	"fmt"
	"log"
	"os"
	"os/signal" // For catching Ctrl+C
	"syscall"
)

func main() {
	// ── Step 1: Parse command-line flags ──────────────────────────────
	// When you run: go run . -mode=producer
	// Go reads "-mode=producer" and stores "producer" in the 'mode' variable
	mode := flag.String("mode", "", "Run mode: 'producer' or 'consumer'")
	flag.Parse()

	// Show usage if no mode specified
	if *mode == "" {
		fmt.Println("╔═══════════════════════════════════════════════════╗")
		fmt.Println("║       Kafka Stream Processor - by Pavan          ║")
		fmt.Println("╠═══════════════════════════════════════════════════╣")
		fmt.Println("║                                                   ║")
		fmt.Println("║  Usage:                                           ║")
		fmt.Println("║    go run . -mode=producer   → Send events        ║")
		fmt.Println("║    go run . -mode=consumer   → Process events     ║")
		fmt.Println("║                                                   ║")
		fmt.Println("║  Prerequisites:                                   ║")
		fmt.Println("║    docker compose up -d      → Start Kafka & DB   ║")
		fmt.Println("║                                                   ║")
		fmt.Println("╚═══════════════════════════════════════════════════╝")
		os.Exit(0)
	}

	// ── Step 2: Set up graceful shutdown ──────────────────────────────
	// context.WithCancel creates a "cancellation signal" that we can pass
	// to our producer/consumer. When Ctrl+C is pressed, we cancel the
	// context, and the producer/consumer stop gracefully.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // Clean up the context when main exits

	// Listen for Ctrl+C (SIGINT) or kill signal (SIGTERM)
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Run this in a goroutine (background thread)
	// When Ctrl+C is pressed, it cancels the context
	go func() {
		sig := <-sigChan // Wait for the signal
		log.Printf("\n⚠️  Received signal: %v. Shutting down gracefully...\n", sig)
		cancel() // Cancel the context → stops producer/consumer
	}()

	// ── Step 3: Run the selected mode ────────────────────────────────
	// Settings come from environment variables (see config.go).
	cfg := LoadConfig()
	var err error

	switch *mode {
	case "producer":
		log.Println("🚀 Starting Kafka Stream Processor in PRODUCER mode...")
		shutdownTracing := InitTracing(ctx, "go-order-simulator")
		defer shutdownTracing()
		err = StartProducer(ctx, cfg)

	case "consumer":
		log.Println("🚀 Starting Kafka Stream Processor in CONSUMER mode...")
		shutdownTracing := InitTracing(ctx, "go-order-archiver")
		defer shutdownTracing()
		err = StartConsumer(ctx, cfg)

	default:
		fmt.Printf("❌ Unknown mode: '%s'. Use 'producer' or 'consumer'\n", *mode)
		os.Exit(1)
	}

	// ── Step 4: Handle any errors ────────────────────────────────────
	if err != nil {
		log.Printf("❌ Application error: %v\n", err)
		os.Exit(1)
	}

	log.Println("✅ Shutdown complete. Goodbye!")
}
