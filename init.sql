-- init.sql
-- This file runs automatically when PostgreSQL starts for the first time
-- It creates the table where the Go consumer archives every order event
-- (new orders plus the confirmed/cancelled updates from the saga).
--
-- NOTE: Postgres only runs this on an EMPTY data volume. If you ran the old
-- version before, reset with: docker compose down -v

-- Create the events table
CREATE TABLE IF NOT EXISTS order_events (
    id              SERIAL PRIMARY KEY,          -- Auto-incrementing ID
    event_id        VARCHAR(50) UNIQUE NOT NULL,  -- Unique event ID (for deduplication)
    order_id        VARCHAR(50) NOT NULL,         -- Same for every event of one order
    customer_id     VARCHAR(50) NOT NULL,         -- Who placed it (used by fraud detection)
    customer_name   VARCHAR(100) NOT NULL,        -- Who placed the order
    item            VARCHAR(200) NOT NULL,        -- What was ordered
    quantity        INTEGER NOT NULL,             -- How many
    price           DECIMAL(10,2) NOT NULL,       -- Price per unit
    total_amount    DECIMAL(10,2) NOT NULL,       -- quantity * price
    order_status    VARCHAR(20) NOT NULL,         -- pending, confirmed, cancelled
    city            VARCHAR(50) NOT NULL,         -- City of the order
    source          VARCHAR(50) NOT NULL DEFAULT '', -- go-simulator or order-service
    reason          VARCHAR(255) NOT NULL DEFAULT '', -- Why an order was cancelled
    created_at      TIMESTAMP NOT NULL,           -- When the order was placed
    ingested_at     TIMESTAMP DEFAULT NOW()       -- When we stored it in PostgreSQL
);

-- event_id already has an index because it is UNIQUE.

-- Look up the full history of one order
CREATE INDEX IF NOT EXISTS idx_order_id ON order_events(order_id);

-- Create an index on city for analytics queries
CREATE INDEX IF NOT EXISTS idx_city ON order_events(city);

-- Create an index on created_at for time-based queries
CREATE INDEX IF NOT EXISTS idx_created_at ON order_events(created_at);

-- Print confirmation
DO $$
BEGIN
    RAISE NOTICE 'Database initialized successfully! Table: order_events';
END $$;
