package com.pavan.kafka.payment;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

/** A customer that fraud detection flagged. Payments are declined until the flag expires. */
@Entity
@Table(name = "flagged_customers")
public class FlaggedCustomer {

    @Id
    @Column(name = "customer_id")
    private String customerId;
    private Instant flaggedUntil;
    private String reason;

    protected FlaggedCustomer() {
    }

    FlaggedCustomer(String customerId) {
        this.customerId = customerId;
    }

    void flag(Instant until, String why) {
        if (flaggedUntil == null || until.isAfter(flaggedUntil)) {
            flaggedUntil = until;
        }
        reason = why;
    }

    public String getCustomerId() {
        return customerId;
    }

    public Instant getFlaggedUntil() {
        return flaggedUntil;
    }

    public String getReason() {
        return reason;
    }
}
