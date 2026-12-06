// config.go
// Reads settings from environment variables, with defaults that work when you
// run the Go app on your laptop against `docker compose up`.
//
// Inside docker compose the same binary gets KAFKA_BROKERS=kafka:29092,
// POSTGRES_HOST=postgres and so on.

package main

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds every setting the producer and consumer need.
type Config struct {
	KafkaBrokers     []string
	Topic            string
	GroupID          string
	PostgresHost     string
	PostgresPort     string
	PostgresUser     string
	PostgresPassword string
	PostgresDB       string
	ProducerInterval time.Duration // Pause between two simulated orders
	FraudBurstEvery  int           // Every N orders, one customer fires a burst (0 = never)
	FraudBurstSize   int           // How many orders the burst has
}

// LoadConfig reads the configuration from the environment.
func LoadConfig() Config {
	return Config{
		KafkaBrokers:     strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ","),
		Topic:            env("KAFKA_TOPIC", "order-events"),
		GroupID:          env("KAFKA_GROUP_ID", "order-processor-group"),
		PostgresHost:     env("POSTGRES_HOST", "localhost"),
		PostgresPort:     env("POSTGRES_PORT", "5432"),
		PostgresUser:     env("POSTGRES_USER", "olake_user"),
		PostgresPassword: env("POSTGRES_PASSWORD", "olake_pass"),
		PostgresDB:       env("POSTGRES_DB", "stream_db"),
		ProducerInterval: envDuration("PRODUCER_INTERVAL", time.Second),
		FraudBurstEvery:  envInt("FRAUD_BURST_EVERY", 100),
		FraudBurstSize:   envInt("FRAUD_BURST_SIZE", 15),
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if v, err := strconv.Atoi(os.Getenv(key)); err == nil {
		return v
	}
	return fallback
}

func envDuration(key string, fallback time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(key)); err == nil {
		return v
	}
	return fallback
}
