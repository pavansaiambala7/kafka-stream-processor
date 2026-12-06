package com.pavan.kafka.fraud;

import com.pavan.kafka.common.events.FraudAlert;
import com.pavan.kafka.common.events.OrderEvent;
import com.pavan.kafka.common.events.Topics;
import com.pavan.kafka.common.json.EventJson;
import io.micrometer.tracing.propagation.Propagator;
import java.time.Instant;
import java.util.UUID;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.WindowStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Real-time fraud detection:
 * <pre>
 *   order-events (key order_id)
 *     → only new (pending) orders
 *     → re-key by customer_id               (repartition topic)
 *     → 1-minute tumbling window per customer
 *     → count orders and sum amounts         (state store "customer-activity")
 *     → the update that crosses a threshold
 *     → fraud-alerts (key customer_id)
 * </pre>
 * An alert is raised the moment the threshold is crossed, not when the window
 * closes, and only once per customer per window.
 */
public final class FraudTopology {

    public static final String ACTIVITY_STORE = "customer-activity";
    private static final Logger log = LoggerFactory.getLogger(FraudTopology.class);

    private FraudTopology() {
    }

    public static KStream<String, String> build(StreamsBuilder builder, FraudRules rules, Propagator propagator) {
        KStream<String, String> alerts = builder
                .stream(Topics.ORDER_EVENTS, Consumed.with(Serdes.String(), Serdes.String()))
                .mapValues(FraudTopology::parse)
                .filter((orderId, order) -> order != null && order.isPending() && order.customerId() != null)
                .selectKey((orderId, order) -> order.customerId())
                .groupByKey(Grouped.with("orders-by-customer", Serdes.String(), JsonSerde.of(OrderEvent.class)))
                .windowedBy(TimeWindows.ofSizeAndGrace(rules.window(), rules.grace()))
                .aggregate(CustomerActivity::empty,
                        (customerId, order, activity) -> activity.add(order, rules),
                        Materialized.<String, CustomerActivity, WindowStore<Bytes, byte[]>>as(ACTIVITY_STORE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(JsonSerde.of(CustomerActivity.class))
                                // Without this, the cache could merge the "threshold crossed"
                                // update with later ones and the alert would be lost.
                                .withCachingDisabled())
                .toStream()
                .filter((window, activity) -> activity != null && activity.newAlert() != null)
                .map((window, activity) -> KeyValue.pair(window.key(), EventJson.write(toAlert(window, activity))))
                .processValues(() -> new TracingProcessor(propagator));

        alerts.peek((customerId, alert) -> log.warn("Fraud alert for {}: {}", customerId, alert))
                .to(Topics.FRAUD_ALERTS, Produced.with(Serdes.String(), Serdes.String()));
        return alerts;
    }

    private static FraudAlert toAlert(Windowed<String> window, CustomerActivity activity) {
        return new FraudAlert(UUID.randomUUID().toString(), window.key(), activity.newAlert(),
                activity.orderCount(), activity.totalAmount(), window.window().startTime(),
                window.window().endTime(), Instant.now());
    }

    private static OrderEvent parse(String json) {
        try {
            return EventJson.read(json, OrderEvent.class);
        } catch (RuntimeException e) {
            log.warn("Skipping order event that is not valid JSON: {}", e.getMessage());
            return null;
        }
    }
}
