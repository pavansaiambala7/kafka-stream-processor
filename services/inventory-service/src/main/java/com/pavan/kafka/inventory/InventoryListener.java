package com.pavan.kafka.inventory;

import com.pavan.kafka.common.events.OrderEvent;
import com.pavan.kafka.common.events.PaymentEvent;
import com.pavan.kafka.common.events.Topics;
import com.pavan.kafka.common.inbox.IdempotentConsumer;
import com.pavan.kafka.common.json.EventJson;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class InventoryListener {

    private final InventoryService service;
    private final IdempotentConsumer inbox;

    public InventoryListener(InventoryService service, IdempotentConsumer inbox) {
        this.service = service;
        this.inbox = inbox;
    }

    @KafkaListener(topics = Topics.ORDER_EVENTS)
    @Transactional
    public void onOrderEvent(String payload) {
        OrderEvent event = EventJson.read(payload, OrderEvent.class);
        if (event.isPending() && inbox.firstDelivery(event.eventId())) {
            service.reserve(event);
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
            case PAYMENT_FAILED -> service.release(event.orderId(), event.customerId(), event.reason());
            case PAYMENT_COMPLETED -> service.commit(event.orderId());
        }
    }
}
