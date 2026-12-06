-- Shared by every service that has a database (see com.pavan.kafka.common).

-- Transactional outbox: messages written with the business change, sent by OutboxRelay.
CREATE TABLE outbox_messages (
    id           BIGSERIAL PRIMARY KEY,
    topic        VARCHAR(255) NOT NULL,
    message_key  VARCHAR(255) NOT NULL,
    payload      TEXT         NOT NULL,
    traceparent  VARCHAR(255),
    tracestate   VARCHAR(512),
    created_at   TIMESTAMPTZ  NOT NULL,
    published_at TIMESTAMPTZ
);
CREATE INDEX idx_outbox_unpublished ON outbox_messages (id) WHERE published_at IS NULL;

-- Idempotent consumer: event IDs already handled.
CREATE TABLE processed_events (
    event_id     VARCHAR(100) PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL
);
