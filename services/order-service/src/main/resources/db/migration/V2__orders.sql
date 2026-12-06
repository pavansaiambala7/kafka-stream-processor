CREATE TABLE orders (
    order_id      VARCHAR(64) PRIMARY KEY,
    customer_id   VARCHAR(64)    NOT NULL,
    customer_name VARCHAR(128)   NOT NULL,
    item          VARCHAR(128)   NOT NULL,
    quantity      INTEGER        NOT NULL,
    price         NUMERIC(10, 2) NOT NULL,
    total_amount  NUMERIC(12, 2) NOT NULL,
    city          VARCHAR(64)    NOT NULL,
    status        VARCHAR(16)    NOT NULL,
    reason        VARCHAR(255)   NOT NULL DEFAULT '',
    source        VARCHAR(64)    NOT NULL,
    created_at    TIMESTAMPTZ    NOT NULL,
    updated_at    TIMESTAMPTZ    NOT NULL,
    version       BIGINT         NOT NULL DEFAULT 0
);
CREATE INDEX idx_orders_status_created ON orders (status, created_at DESC);
