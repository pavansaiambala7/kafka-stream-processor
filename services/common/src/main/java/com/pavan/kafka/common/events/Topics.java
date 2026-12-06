package com.pavan.kafka.common.events;

/** Kafka topic names. See schema/README.md for who writes and reads each one. */
public final class Topics {
    /** Order lifecycle events, keyed by order_id. Shared with the Go producer and consumer. */
    public static final String ORDER_EVENTS = "order-events";
    /** Results of stock reservation, keyed by order_id. */
    public static final String INVENTORY_EVENTS = "inventory-events";
    /** Results of payment, keyed by order_id. */
    public static final String PAYMENT_EVENTS = "payment-events";
    /** Fraud alerts from Kafka Streams, keyed by customer_id. */
    public static final String FRAUD_ALERTS = "fraud-alerts";

    private Topics() {
    }
}
