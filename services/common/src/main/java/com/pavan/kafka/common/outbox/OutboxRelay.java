package com.pavan.kafka.common.outbox;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Sends outbox messages to Kafka in the order they were written, then marks
 * them as sent. If Kafka is down, the transaction rolls back and the same
 * messages are tried again on the next poll, so nothing is lost.
 */
@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository repository;
    private final KafkaTemplate<String, String> kafka;
    private final TransactionTemplate tx;
    private final Tracer tracer;
    private final Propagator propagator;
    private final int batchSize;

    public OutboxRelay(OutboxRepository repository, KafkaTemplate<String, String> kafka, TransactionTemplate tx,
            Tracer tracer, Propagator propagator, @Value("${outbox.batch-size:100}") int batchSize) {
        this.repository = repository;
        this.kafka = kafka;
        this.tx = tx;
        this.tracer = tracer;
        this.propagator = propagator;
        this.batchSize = batchSize;
    }

    @Scheduled(fixedDelayString = "${outbox.poll-interval-ms:200}")
    public void relay() {
        try {
            Integer sent;
            do {
                sent = tx.execute(status -> sendBatch());
            } while (sent != null && sent == batchSize);
        } catch (Exception e) {
            log.warn("Outbox relay failed, will retry: {}", e.getMessage());
        }
    }

    private int sendBatch() {
        List<OutboxMessage> batch = repository.lockUnpublished(batchSize);
        for (OutboxMessage message : batch) {
            send(message);
            message.markPublished();
        }
        return batch.size();
    }

    private void send(OutboxMessage message) {
        // Continue the trace of the request or message that created this outbox row.
        Map<String, String> carrier = new HashMap<>();
        if (message.getTraceparent() != null) {
            carrier.put("traceparent", message.getTraceparent());
        }
        if (message.getTracestate() != null) {
            carrier.put("tracestate", message.getTracestate());
        }
        Span span = propagator.extract(carrier, Map::get)
                .name("outbox relay " + message.getTopic())
                .tag("outbox.id", String.valueOf(message.getId()))
                .start();
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            kafka.send(message.getTopic(), message.getMessageKey(), message.getPayload()).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            span.error(e);
            throw new IllegalStateException("Interrupted while sending outbox message " + message.getId(), e);
        } catch (Exception e) {
            span.error(e);
            throw new IllegalStateException("Could not send outbox message " + message.getId(), e);
        } finally {
            span.end();
        }
    }

    /** Sent messages are kept for a day to help debugging, then removed. */
    @Scheduled(fixedDelayString = "PT1H", initialDelayString = "PT1M")
    public void cleanUp() {
        Integer removed = tx.execute(status -> repository.deletePublishedBefore(Instant.now().minus(Duration.ofDays(1))));
        if (removed != null && removed > 0) {
            log.info("Removed {} sent outbox messages", removed);
        }
    }
}
