package com.pavan.kafka.order;

import com.pavan.kafka.common.events.OrderEvent;
import com.pavan.kafka.common.events.Topics;
import com.pavan.kafka.common.outbox.Outbox;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * The order side of the saga. It starts orders and records how they end;
 * it never calls inventory or payment directly (choreography, not orchestration).
 */
@Service
public class OrderService {

    static final String SOURCE = "order-service";
    private static final DateTimeFormatter ORDER_DAY = DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);
    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orders;
    private final Outbox outbox;

    public OrderService(OrderRepository orders, Outbox outbox) {
        this.orders = orders;
        this.outbox = outbox;
    }

    /** A new order from the REST API: save it and announce it, in one transaction. */
    @Transactional
    public Order create(CreateOrderRequest request) {
        Instant now = Instant.now();
        OrderEvent event = new OrderEvent(UUID.randomUUID().toString(), newOrderId(now), request.customerId(),
                request.customerName(), request.item(), request.quantity(), request.price(),
                request.price().multiply(BigDecimal.valueOf(request.quantity())), OrderEvent.PENDING,
                request.city(), SOURCE, "", now);
        Order order = orders.save(Order.from(event));
        outbox.publish(Topics.ORDER_EVENTS, event.orderId(), event);
        log.info("Created order {} for {}", order.getOrderId(), order.getCustomerId());
        return order;
    }

    /** A new order announced by someone else (the Go simulator): start tracking it. */
    @Transactional
    public void track(OrderEvent event) {
        if (!orders.existsById(event.orderId())) {
            orders.save(Order.from(event));
        }
    }

    @Transactional
    public void confirm(String orderId) {
        finish(orderId, OrderEvent.CONFIRMED, "");
    }

    @Transactional
    public void cancel(String orderId, String reason) {
        finish(orderId, OrderEvent.CANCELLED, reason);
    }

    private void finish(String orderId, String status, String reason) {
        // The result can arrive before we have seen the order itself (different
        // topics, different partitions). Throwing makes Kafka retry it shortly.
        Order order = orders.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
        if (order.finish(status, reason)) {
            outbox.publish(Topics.ORDER_EVENTS, orderId, order.toEvent().withStatus(status, reason, SOURCE));
            log.info("Order {} {}{}", orderId, status, reason.isEmpty() ? "" : " (" + reason + ")");
        }
    }

    private static String newOrderId(Instant now) {
        String day = ORDER_DAY.format(now);
        return "ORD-" + day + "-" + UUID.randomUUID().toString().substring(0, 8);
    }
}
