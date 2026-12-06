package com.pavan.kafka.payment;

import java.time.Instant;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class PaymentController {

    private final PaymentRepository payments;
    private final FlaggedCustomerRepository flagged;

    public PaymentController(PaymentRepository payments, FlaggedCustomerRepository flagged) {
        this.payments = payments;
        this.flagged = flagged;
    }

    @GetMapping("/payments/{orderId}")
    public ResponseEntity<Payment> payment(@PathVariable String orderId) {
        return ResponseEntity.of(payments.findById(orderId));
    }

    /** Customers currently blocked by fraud detection. */
    @GetMapping("/flagged-customers")
    public List<FlaggedCustomer> flagged() {
        return flagged.findByFlaggedUntilAfter(Instant.now());
    }
}
