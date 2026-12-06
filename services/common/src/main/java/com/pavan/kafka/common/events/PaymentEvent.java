package com.pavan.kafka.common.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Outcome of charging the customer, on the {@code payment-events} topic. */
public record PaymentEvent(
        String eventId,
        String orderId,
        Type type,
        String customerId,
        BigDecimal amount,
        String reason,
        Instant occurredAt) {

    public enum Type {
        PAYMENT_COMPLETED,
        PAYMENT_FAILED
    }

    public static PaymentEvent of(Type type, String orderId, String customerId, BigDecimal amount, String reason) {
        return new PaymentEvent(UUID.randomUUID().toString(), orderId, type, customerId, amount,
                reason == null ? "" : reason, Instant.now());
    }
}
