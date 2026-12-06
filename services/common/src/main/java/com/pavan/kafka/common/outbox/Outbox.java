package com.pavan.kafka.common.outbox;

import com.pavan.kafka.common.json.EventJson;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import java.util.HashMap;
import java.util.Map;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Transactional outbox: services call {@link #publish} instead of KafkaTemplate.
 *
 * <p>Writing to the database and sending to Kafka are two systems, so doing both
 * directly can leave them out of step (the "dual write" problem: the order is
 * saved but the event is lost, or the event is sent but the save rolls back).
 * Here the message is saved in the caller's transaction, and {@link OutboxRelay}
 * sends it afterwards. Delivery is at least once, which is why every consumer
 * drops duplicates with {@code IdempotentConsumer}.
 */
@Component
public class Outbox {

    private final OutboxRepository repository;
    private final Tracer tracer;
    private final Propagator propagator;

    public Outbox(OutboxRepository repository, Tracer tracer, Propagator propagator) {
        this.repository = repository;
        this.tracer = tracer;
        this.propagator = propagator;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void publish(String topic, String key, Object event) {
        Map<String, String> trace = new HashMap<>();
        TraceContext current = tracer.currentTraceContext().context();
        if (current != null) {
            propagator.inject(current, trace, Map::put);
        }
        repository.save(new OutboxMessage(topic, key, EventJson.write(event),
                trace.get("traceparent"), trace.get("tracestate")));
    }
}
