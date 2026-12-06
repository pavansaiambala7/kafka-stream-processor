package com.pavan.kafka.payment;

import com.pavan.kafka.common.events.FraudAlert;
import com.pavan.kafka.common.events.InventoryEvent;
import com.pavan.kafka.common.events.Topics;
import com.pavan.kafka.common.inbox.IdempotentConsumer;
import com.pavan.kafka.common.json.EventJson;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class PaymentListener {

    private final PaymentService service;
    private final IdempotentConsumer inbox;

    public PaymentListener(PaymentService service, IdempotentConsumer inbox) {
        this.service = service;
        this.inbox = inbox;
    }

    @KafkaListener(topics = Topics.INVENTORY_EVENTS)
    @Transactional
    public void onInventoryEvent(String payload) {
        InventoryEvent event = EventJson.read(payload, InventoryEvent.class);
        if (event.type() == InventoryEvent.Type.STOCK_RESERVED && inbox.firstDelivery(event.eventId())) {
            service.charge(event);
        }
    }

    @KafkaListener(topics = Topics.FRAUD_ALERTS)
    @Transactional
    public void onFraudAlert(String payload) {
        FraudAlert alert = EventJson.read(payload, FraudAlert.class);
        if (inbox.firstDelivery(alert.alertId())) {
            service.flag(alert);
        }
    }
}
