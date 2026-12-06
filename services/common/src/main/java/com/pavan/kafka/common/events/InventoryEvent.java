package com.pavan.kafka.common.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Outcome of a stock operation, on the {@code inventory-events} topic. */
public record InventoryEvent(
        String eventId,
        String orderId,
        Type type,
        String customerId,
        String item,
        int quantity,
        BigDecimal totalAmount,
        String reason,
        Instant occurredAt) {

    public enum Type {
        /** Stock is held for the order; payment can go ahead. */
        STOCK_RESERVED,
        /** Not enough stock; the order must be cancelled. */
        STOCK_REJECTED,
        /** Compensation: a reservation was undone because payment failed. */
        STOCK_RELEASED
    }

    public static InventoryEvent of(Type type, OrderEvent order, String reason) {
        return new InventoryEvent(UUID.randomUUID().toString(), order.orderId(), type, order.customerId(),
                order.item(), order.quantity(), order.totalAmount(), reason == null ? "" : reason, Instant.now());
    }
}
