CREATE TABLE payments (
    order_id    VARCHAR(64) PRIMARY KEY,
    customer_id VARCHAR(64)    NOT NULL,
    amount      NUMERIC(12, 2) NOT NULL,
    status      VARCHAR(32)    NOT NULL,
    reason      VARCHAR(255)   NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ    NOT NULL
);

CREATE TABLE flagged_customers (
    customer_id   VARCHAR(64) PRIMARY KEY,
    flagged_until TIMESTAMPTZ NOT NULL,
    reason        VARCHAR(255)
);
