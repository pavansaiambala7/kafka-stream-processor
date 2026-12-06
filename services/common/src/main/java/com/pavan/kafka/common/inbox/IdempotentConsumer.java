package com.pavan.kafka.common.inbox;

import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Idempotent consumer (inbox) pattern. Kafka delivers at least once, so the
 * same event can arrive twice (after a rebalance, a crash before the offset
 * commit, or an outbox retry). Call {@link #firstDelivery} inside the
 * listener's transaction: the event_id is recorded together with the
 * business change, so either both happen or neither does.
 */
@Component
public class IdempotentConsumer {

    private final ProcessedEventRepository repository;

    public IdempotentConsumer(ProcessedEventRepository repository) {
        this.repository = repository;
    }

    /** True the first time an event_id is seen; false for a duplicate. */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean firstDelivery(String eventId) {
        if (repository.existsById(eventId)) {
            return false;
        }
        repository.saveAndFlush(new ProcessedEvent(eventId));
        return true;
    }
}
