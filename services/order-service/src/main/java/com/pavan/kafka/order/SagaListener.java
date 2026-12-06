package com.pavan.kafka.order;

import com.pavan.kafka.common.events.InventoryEvent;
import com.pavan.kafka.common.events.OrderEvent;
import com.pavan.kafka.common.events.PaymentEvent;
import com.pavan.kafka.common.events.Topics;
import com.pavan.kafka.common.inbox.IdempotentConsumer;
import com.pavan.kafka.common.json.EventJson;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * How order-service hears about the rest of the saga:
 * <pre>
 *   order-events     pending           → start tracking orders created by the Go simulator
 *   inventory-events STOCK_REJECTED    → cancel (out of stock)
 *   payment-events   PAYMENT_COMPLETED → confirm
 *   payment-events   PAYMENT_FAILED    → cancel (inventory releases the stock on its own)
 * </pre>
 */
@Component
public class SagaListener {

    private final OrderService service;
    private final IdempotentConsumer inbox;

    public SagaListener(OrderService service, IdempotentConsumer inbox) {
        this.service = service;
        this.inbox = inbox;
    }

    @KafkaListener(topics = Topics.ORDER_EVENTS)
    @Transactional
    public void onOrderEvent(String payload) {
        OrderEvent event = EventJson.read(payload, OrderEvent.class);
        if (event.isPending() && !OrderService.SOURCE.equals(event.source()) && inbox.firstDelivery(event.eventId())) {
            service.track(event);
        }
    }

    @KafkaListener(topics = Topics.INVENTORY_EVENTS)
    @Transactional
    public void onInventoryEvent(String payload) {
        InventoryEvent event = EventJson.read(payload, InventoryEvent.class);
        if (event.type() == InventoryEvent.Type.STOCK_REJECTED && inbox.firstDelivery(event.eventId())) {
            service.cancel(event.orderId(), event.reason());
        }
    }

    @KafkaListener(topics = Topics.PAYMENT_EVENTS)
    @Transactional
    public void onPaymentEvent(String payload) {
        PaymentEvent event = EventJson.read(payload, PaymentEvent.class);
        if (!inbox.firstDelivery(event.eventId())) {
            return;
        }
        switch (event.type()) {
            case PAYMENT_COMPLETED -> service.confirm(event.orderId());
            case PAYMENT_FAILED -> service.cancel(event.orderId(), event.reason());
        }
    }
}
