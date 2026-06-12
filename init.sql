-- init.sql
-- This file runs automatically when PostgreSQL starts for the first time
-- It creates the table where our Kafka consumer will store events

-- Create the events table
CREATE TABLE IF NOT EXISTS order_events (
    id              SERIAL PRIMARY KEY,          -- Auto-incrementing ID
    event_id        VARCHAR(50) UNIQUE NOT NULL,  -- Unique event ID (for deduplication)
    customer_name   VARCHAR(100) NOT NULL,        -- Who placed the order
    item            VARCHAR(200) NOT NULL,        -- What was ordered
    quantity        INTEGER NOT NULL,             -- How many
    price           DECIMAL(10,2) NOT NULL,       -- Price per unit
    total_amount    DECIMAL(10,2) NOT NULL,       -- quantity * price
    order_status    VARCHAR(20) NOT NULL,         -- pending, confirmed, delivered, cancelled
    city            VARCHAR(50) NOT NULL,         -- City of the order
    created_at      TIMESTAMP NOT NULL,           -- When the order was placed
    ingested_at     TIMESTAMP DEFAULT NOW()       -- When we stored it in PostgreSQL
);

-- Create an index on event_id for fast duplicate checking
CREATE INDEX IF NOT EXISTS idx_event_id ON order_events(event_id);

-- Create an index on city for analytics queries
CREATE INDEX IF NOT EXISTS idx_city ON order_events(city);

-- Create an index on created_at for time-based queries
CREATE INDEX IF NOT EXISTS idx_created_at ON order_events(created_at);

-- Print confirmation
DO $$
BEGIN
    RAISE NOTICE 'Database initialized successfully! Table: order_events';
END $$;
