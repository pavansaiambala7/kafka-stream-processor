package com.pavan.kafka.fraud;

import java.math.BigDecimal;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Thresholds for one customer inside one window.
 *
 * @param window      length of each tumbling window
 * @param grace       how long a window still accepts late events
 * @param maxOrders   more orders than this in a window raises ORDER_VELOCITY
 * @param maxAmount   more money than this in a window raises AMOUNT_VELOCITY
 */
@ConfigurationProperties("fraud")
public record FraudRules(Duration window, Duration grace, long maxOrders, BigDecimal maxAmount) {
}
