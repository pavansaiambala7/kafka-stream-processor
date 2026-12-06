package com.pavan.kafka.fraud;

import com.pavan.kafka.common.events.FraudAlert;
import com.pavan.kafka.common.events.OrderEvent;
import java.math.BigDecimal;

/**
 * Running totals for one customer in one window (the Kafka Streams aggregate).
 *
 * @param alerted  an alert was already raised for this window, so we do not repeat it
 * @param newAlert set only on the update that crossed a threshold; that update becomes the alert
 */
public record CustomerActivity(long orderCount, BigDecimal totalAmount, boolean alerted, FraudAlert.Rule newAlert) {

    public static CustomerActivity empty() {
        return new CustomerActivity(0, BigDecimal.ZERO, false, null);
    }

    public CustomerActivity add(OrderEvent order, FraudRules rules) {
        long count = orderCount + 1;
        BigDecimal total = totalAmount.add(order.totalAmount() == null ? BigDecimal.ZERO : order.totalAmount());

        FraudAlert.Rule crossed = null;
        if (!alerted) {
            if (count > rules.maxOrders()) {
                crossed = FraudAlert.Rule.ORDER_VELOCITY;
            } else if (total.compareTo(rules.maxAmount()) > 0) {
                crossed = FraudAlert.Rule.AMOUNT_VELOCITY;
            }
        }
        return new CustomerActivity(count, total, alerted || crossed != null, crossed);
    }
}
