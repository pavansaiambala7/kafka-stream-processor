package com.pavan.kafka.fraud;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.propagation.Propagator;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;

/**
 * Kafka Streams has no built-in tracing. Kafka Streams does carry the headers
 * of the order that triggered the alert through the repartition topic and the
 * aggregation, so this processor continues that trace with a "fraud alert"
 * span and writes the new span's traceparent on the alert. In Jaeger, the
 * alert then shows up inside the trace of the order that crossed the limit.
 */
class TracingProcessor implements FixedKeyProcessor<String, String, String> {

    private static final Propagator.Getter<Headers> GETTER = (headers, key) -> {
        Header header = headers.lastHeader(key);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    };

    private static final Propagator.Setter<Headers> SETTER = (headers, key, value) -> {
        headers.remove(key);
        headers.add(key, value.getBytes(StandardCharsets.UTF_8));
    };

    private final Propagator propagator;
    private FixedKeyProcessorContext<String, String> context;

    TracingProcessor(Propagator propagator) {
        this.propagator = propagator;
    }

    @Override
    public void init(FixedKeyProcessorContext<String, String> context) {
        this.context = context;
    }

    @Override
    public void process(FixedKeyRecord<String, String> record) {
        Span span = propagator.extract(record.headers(), GETTER)
                .name("fraud alert")
                .kind(Span.Kind.PRODUCER)
                .tag("customer.id", record.key())
                .tag("messaging.destination.name", "fraud-alerts")
                .start();
        try {
            Headers headers = new RecordHeaders(record.headers().toArray());
            propagator.inject(span.context(), headers, SETTER);
            context.forward(record.withHeaders(headers));
        } finally {
            span.end();
        }
    }
}
