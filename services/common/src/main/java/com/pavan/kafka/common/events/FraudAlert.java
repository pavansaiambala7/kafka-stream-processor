package com.pavan.kafka.common.events;

import java.math.BigDecimal;
import java.time.Instant;

/** A customer whose activity in one time window looks like fraud, on the {@code fraud-alerts} topic. */
public record FraudAlert(
        String alertId,
        String customerId,
        Rule rule,
        long orderCount,
        BigDecimal totalAmount,
        Instant windowStart,
        Instant windowEnd,
        Instant detectedAt) {

    public enum Rule {
        /** Too many orders in the window. */
        ORDER_VELOCITY,
        /** Too much money spent in the window. */
        AMOUNT_VELOCITY
    }
}
