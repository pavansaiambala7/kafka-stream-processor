package com.pavan.kafka.common.events;

import com.fasterxml.jackson.annotation.JsonIgnore;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * One event in an order's life on the {@code order-events} topic.
 * Same JSON shape as the Go {@code OrderEvent} struct (schema/examples/order-event.json).
 */
public record OrderEvent(
        String eventId,
        String orderId,
        String customerId,
        String customerName,
        String item,
        int quantity,
        BigDecimal price,
        BigDecimal totalAmount,
        String orderStatus,
        String city,
        String source,
        String reason,
        Instant createdAt) {

    public static final String PENDING = "pending";
    public static final String CONFIRMED = "confirmed";
    public static final String CANCELLED = "cancelled";

    @JsonIgnore
    public boolean isPending() {
        return PENDING.equals(orderStatus);
    }

    /** A copy of this event with a new status, a new event_id and the current time. */
    public OrderEvent withStatus(String status, String newReason, String newSource) {
        return new OrderEvent(UUID.randomUUID().toString(), orderId, customerId, customerName, item, quantity,
                price, totalAmount, status, city, newSource, newReason == null ? "" : newReason, Instant.now());
    }
}
