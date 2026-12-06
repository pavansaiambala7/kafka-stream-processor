package com.pavan.kafka.payment;

import com.pavan.kafka.common.events.FraudAlert;
import com.pavan.kafka.common.events.InventoryEvent;
import com.pavan.kafka.common.events.PaymentEvent;
import com.pavan.kafka.common.events.Topics;
import com.pavan.kafka.common.outbox.Outbox;
import java.time.Duration;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository payments;
    private final FlaggedCustomerRepository flagged;
    private final PaymentPolicy policy;
    private final Outbox outbox;
    private final Duration flagDuration;

    public PaymentService(PaymentRepository payments, FlaggedCustomerRepository flagged, PaymentPolicy policy,
            Outbox outbox, @Value("${payment.fraud-flag-duration:PT10M}") Duration flagDuration) {
        this.payments = payments;
        this.flagged = flagged;
        this.policy = policy;
        this.outbox = outbox;
        this.flagDuration = flagDuration;
    }

    /** Stock is reserved: charge the customer and say how it went. */
    @Transactional
    public void charge(InventoryEvent reserved) {
        if (payments.existsById(reserved.orderId())) {
            return;
        }
        Instant flaggedUntil = flagged.findById(reserved.customerId())
                .map(FlaggedCustomer::getFlaggedUntil).orElse(null);
        PaymentPolicy.Decision decision = policy.decide(reserved.totalAmount(), flaggedUntil, Instant.now());

        PaymentEvent.Type type = decision.approved() ? PaymentEvent.Type.PAYMENT_COMPLETED
                : PaymentEvent.Type.PAYMENT_FAILED;
        payments.save(new Payment(reserved.orderId(), reserved.customerId(), reserved.totalAmount(), type.name(),
                decision.reason()));
        outbox.publish(Topics.PAYMENT_EVENTS, reserved.orderId(),
                PaymentEvent.of(type, reserved.orderId(), reserved.customerId(), reserved.totalAmount(),
                        decision.reason()));
        log.info("Payment for {} {}{}", reserved.orderId(), type,
                decision.approved() ? "" : " (" + decision.reason() + ")");
    }

    /** Fraud detection says this customer looks suspicious: stop charging them for a while. */
    @Transactional
    public void flag(FraudAlert alert) {
        FlaggedCustomer customer = flagged.findById(alert.customerId())
                .orElseGet(() -> new FlaggedCustomer(alert.customerId()));
        customer.flag(Instant.now().plus(flagDuration),
                alert.rule() + ": " + alert.orderCount() + " orders, ₹" + alert.totalAmount() + " in 1 minute");
        flagged.save(customer);
        log.warn("Customer {} flagged until {} ({})", alert.customerId(), customer.getFlaggedUntil(),
                customer.getReason());
    }
}
