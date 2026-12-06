// database.go
// This file handles all PostgreSQL database operations.
// It connects to the database and inserts events.
//
// WHAT YOU'LL LEARN:
// - How to connect to PostgreSQL from Go
// - How to insert data using prepared statements
// - How to handle duplicate records (deduplication)
// - How to use connection pooling

package main

import (
	"context"
	"database/sql" // Go's built-in database interface
	"fmt"
	"log"
	"time"

	// This is the PostgreSQL driver for Go
	// The underscore "_" means we import it for its side effects only
	// (it registers itself with database/sql automatically)
	_ "github.com/lib/pq"
)

// Database wraps the SQL connection pool
// In Go, we group related data and functions using structs + methods
type Database struct {
	conn *sql.DB // Connection pool (not a single connection!)
}

// NewDatabase creates a new database connection
// Parameters come from environment variables or defaults
func NewDatabase(host, port, user, password, dbname string) (*Database, error) {
	// Build the connection string
	// This tells Go WHERE the database is and HOW to connect
	connStr := fmt.Sprintf(
		"host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		host, port, user, password, dbname,
	)

	// sql.Open doesn't actually connect - it just validates the connection string
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	// Configure connection pool settings
	// These control how many connections Go keeps open to PostgreSQL
	db.SetMaxOpenConns(10)                 // Max 10 simultaneous connections
	db.SetMaxIdleConns(5)                  // Keep 5 idle connections ready
	db.SetConnMaxLifetime(5 * time.Minute) // Refresh connections every 5 mins

	// NOW we actually try to connect (Ping sends a test query)
	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	log.Println("✅ Connected to PostgreSQL successfully!")
	return &Database{conn: db}, nil
}

// InsertEvent stores a single order event into PostgreSQL
// It uses ON CONFLICT to handle duplicates - if an event with the same
// event_id already exists, it simply skips it (no error!)
//
// This is called "deduplication" - preventing the same event from being
// stored twice, which is crucial in streaming systems where messages
// can sometimes be delivered more than once.
func (db *Database) InsertEvent(ctx context.Context, event OrderEvent) error {
	query := `
		INSERT INTO order_events
			(event_id, order_id, customer_id, customer_name, item, quantity, price,
			 total_amount, order_status, city, source, reason, created_at)
		VALUES
			($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		ON CONFLICT (event_id) DO NOTHING
	`
	// $1, $2, etc. are parameterized queries - they prevent SQL injection attacks
	// Never concatenate user input directly into SQL strings!

	_, err := db.conn.ExecContext(ctx, query,
		event.EventID,
		event.OrderID,
		event.CustomerID,
		event.CustomerName,
		event.Item,
		event.Quantity,
		event.Price,
		event.TotalAmount,
		event.OrderStatus,
		event.City,
		event.Source,
		event.Reason,
		event.CreatedAt,
	)

	if err != nil {
		return fmt.Errorf("failed to insert event %s: %w", event.EventID, err)
	}

	return nil
}

// GetEventCount returns how many events are stored in the database
// Useful for monitoring and verification
func (db *Database) GetEventCount() (int, error) {
	var count int
	err := db.conn.QueryRow("SELECT COUNT(*) FROM order_events").Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("failed to count events: %w", err)
	}
	return count, nil
}

// GetCitySummary returns confirmed order count and revenue per city.
// The table holds every event of every order, so we count only the
// "confirmed" events: one per order that made it through the saga.
// This shows a real analytics use case - exactly what companies run on their data lakes!
func (db *Database) GetCitySummary() ([]CitySummary, error) {
	query := `
		SELECT city, COUNT(*) as order_count, COALESCE(SUM(total_amount), 0) as total_revenue
		FROM order_events
		WHERE order_status = 'confirmed'
		GROUP BY city
		ORDER BY total_revenue DESC
	`
	rows, err := db.conn.Query(query)
	if err != nil {
		return nil, fmt.Errorf("failed to query city summary: %w", err)
	}
	defer rows.Close() // Always close rows when done!

	var summaries []CitySummary
	for rows.Next() {
		var s CitySummary
		if err := rows.Scan(&s.City, &s.OrderCount, &s.TotalRevenue); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		summaries = append(summaries, s)
	}
	return summaries, nil
}

// CitySummary holds aggregated data per city
type CitySummary struct {
	City         string
	OrderCount   int
	TotalRevenue float64
}

// Close cleanly shuts down the database connection
func (db *Database) Close() error {
	log.Println("Closing database connection...")
	return db.conn.Close()
}
