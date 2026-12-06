package com.pavan.kafka.order;

import com.pavan.kafka.common.events.OrderEvent;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.math.BigDecimal;
import java.time.Instant;

@Entity
@Table(name = "orders")
public class Order {

    @Id
    @Column(name = "order_id")
    private String orderId;
    private String customerId;
    private String customerName;
    private String item;
    private int quantity;
    private BigDecimal price;
    private BigDecimal totalAmount;
    private String city;
    private String status;
    private String reason;
    private String source;
    private Instant createdAt;
    private Instant updatedAt;

    @Version
    private long version;

    protected Order() {
    }

    static Order from(OrderEvent e) {
        Order o = new Order();
        o.orderId = e.orderId();
        o.customerId = e.customerId();
        o.customerName = e.customerName();
        o.item = e.item();
        o.quantity = e.quantity();
        o.price = e.price();
        o.totalAmount = e.totalAmount();
        o.city = e.city();
        o.status = e.orderStatus();
        o.reason = e.reason() == null ? "" : e.reason();
        o.source = e.source();
        o.createdAt = e.createdAt();
        o.updatedAt = Instant.now();
        return o;
    }

    /** Moves a pending order to its final status. Returns false if it was already final. */
    boolean finish(String newStatus, String why) {
        if (!OrderEvent.PENDING.equals(status)) {
            return false;
        }
        status = newStatus;
        reason = why == null ? "" : why;
        updatedAt = Instant.now();
        return true;
    }

    OrderEvent toEvent() {
        return new OrderEvent(null, orderId, customerId, customerName, item, quantity, price, totalAmount, status,
                city, source, reason, createdAt);
    }

    public String getOrderId() {
        return orderId;
    }

    public String getCustomerId() {
        return customerId;
    }

    public String getCustomerName() {
        return customerName;
    }

    public String getItem() {
        return item;
    }

    public int getQuantity() {
        return quantity;
    }

    public BigDecimal getPrice() {
        return price;
    }

    public BigDecimal getTotalAmount() {
        return totalAmount;
    }

    public String getCity() {
        return city;
    }

    public String getStatus() {
        return status;
    }

    public String getReason() {
        return reason;
    }

    public String getSource() {
        return source;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
