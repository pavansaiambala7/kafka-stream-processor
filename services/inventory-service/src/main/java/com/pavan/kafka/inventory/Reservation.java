package com.pavan.kafka.inventory;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

/** Stock held for one order. */
@Entity
@Table(name = "reservations")
public class Reservation {

    public enum Status {
        RESERVED,
        /** Payment succeeded; the stock is sold. */
        COMMITTED,
        /** Payment failed; the stock went back on the shelf. */
        RELEASED
    }

    @Id
    @Column(name = "order_id")
    private String orderId;
    private String item;
    private int quantity;

    @Enumerated(EnumType.STRING)
    private Status status;
    private Instant updatedAt;

    protected Reservation() {
    }

    Reservation(String orderId, String item, int quantity) {
        this.orderId = orderId;
        this.item = item;
        this.quantity = quantity;
        this.status = Status.RESERVED;
        this.updatedAt = Instant.now();
    }

    void setStatus(Status status) {
        this.status = status;
        this.updatedAt = Instant.now();
    }

    public String getOrderId() {
        return orderId;
    }

    public String getItem() {
        return item;
    }

    public int getQuantity() {
        return quantity;
    }

    public Status getStatus() {
        return status;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
