package com.pavan.kafka.fraud;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

/**
 * Interactive query: reads the live window store of the Kafka Streams app.
 * With several instances each one only holds its own partitions; this demo runs one.
 */
@RestController
public class ActivityController {

    private final StreamsBuilderFactoryBean streams;
    private final FraudRules rules;

    public ActivityController(StreamsBuilderFactoryBean streams, FraudRules rules) {
        this.streams = streams;
        this.rules = rules;
    }

    /** A customer's order count and spend per window over the last 5 windows. */
    @GetMapping("/activity/{customerId}")
    public ResponseEntity<List<Map<String, Object>>> activity(@PathVariable String customerId) {
        KafkaStreams kafkaStreams = streams.getKafkaStreams();
        if (kafkaStreams == null || kafkaStreams.state() != KafkaStreams.State.RUNNING) {
            return ResponseEntity.status(503).build();
        }
        ReadOnlyWindowStore<String, CustomerActivity> store = kafkaStreams.store(StoreQueryParameters
                .fromNameAndType(FraudTopology.ACTIVITY_STORE, QueryableStoreTypes.windowStore()));

        Instant now = Instant.now();
        List<Map<String, Object>> windows = new ArrayList<>();
        try (WindowStoreIterator<CustomerActivity> it = store.fetch(customerId,
                now.minus(rules.window().multipliedBy(5)), now)) {
            it.forEachRemaining(kv -> windows.add(Map.of(
                    "window_start", Instant.ofEpochMilli(kv.key),
                    "order_count", kv.value.orderCount(),
                    "total_amount", kv.value.totalAmount(),
                    "alerted", kv.value.alerted())));
        }
        return ResponseEntity.ok(windows);
    }
}
