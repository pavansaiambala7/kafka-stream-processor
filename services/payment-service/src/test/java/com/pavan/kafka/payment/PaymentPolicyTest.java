package com.pavan.kafka.payment;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class PaymentPolicyTest {

    private final Instant now = Instant.parse("2026-12-06T12:00:00Z");
    private final PaymentPolicy policy = new PaymentPolicy(new BigDecimal("1500"), 0.05, () -> 0.5);

    @Test
    void approvesNormalPayment() {
        assertThat(policy.decide(new BigDecimal("598"), null, now).approved()).isTrue();
    }

    @Test
    void declinesFlaggedCustomer() {
        var decision = policy.decide(new BigDecimal("100"), now.plusSeconds(60), now);
        assertThat(decision.approved()).isFalse();
        assertThat(decision.reason()).contains("fraud");
    }

    @Test
    void expiredFlagNoLongerBlocks() {
        assertThat(policy.decide(new BigDecimal("100"), now.minusSeconds(1), now).approved()).isTrue();
    }

    @Test
    void declinesAboveCardLimit() {
        assertThat(policy.decide(new BigDecimal("1995"), null, now).reason()).contains("card limit");
    }

    @Test
    void declinesRandomlyAtConfiguredRate() {
        var unlucky = new PaymentPolicy(new BigDecimal("1500"), 0.05, () -> 0.01);
        assertThat(unlucky.decide(new BigDecimal("100"), null, now).reason()).isEqualTo("card declined by bank");
    }
}
