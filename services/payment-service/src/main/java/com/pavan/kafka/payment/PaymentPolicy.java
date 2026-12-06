package com.pavan.kafka.payment;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.function.DoubleSupplier;

/**
 * Decides whether a charge goes through. In a real system this is the call to
 * the payment provider; here it is a few simple rules so the saga has both
 * outcomes to handle.
 */
public class PaymentPolicy {

    public record Decision(boolean approved, String reason) {
        static Decision approve() {
            return new Decision(true, "");
        }

        static Decision decline(String reason) {
            return new Decision(false, reason);
        }
    }

    private final BigDecimal cardLimit;
    private final double randomDeclineRate;
    private final DoubleSupplier random;

    public PaymentPolicy(BigDecimal cardLimit, double randomDeclineRate, DoubleSupplier random) {
        this.cardLimit = cardLimit;
        this.randomDeclineRate = randomDeclineRate;
        this.random = random;
    }

    /**
     * @param flaggedUntil when the customer's fraud flag expires, or null if not flagged
     */
    public Decision decide(BigDecimal amount, Instant flaggedUntil, Instant now) {
        if (flaggedUntil != null && flaggedUntil.isAfter(now)) {
            return Decision.decline("customer flagged by fraud detection");
        }
        if (amount.compareTo(cardLimit) > 0) {
            return Decision.decline("amount " + amount + " exceeds card limit " + cardLimit);
        }
        if (random.getAsDouble() < randomDeclineRate) {
            return Decision.decline("card declined by bank");
        }
        return Decision.approve();
    }
}
