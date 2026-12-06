package com.pavan.kafka.common;

import static org.assertj.core.api.Assertions.assertThat;

import com.pavan.kafka.common.events.InventoryEvent;
import com.pavan.kafka.common.events.OrderEvent;
import com.pavan.kafka.common.events.PaymentEvent;
import com.pavan.kafka.common.json.EventJson;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * The JSON files in /schema/examples are the contract between Go and Java.
 * The Go tests (schema_test.go) read the same files.
 */
class SharedSchemaTest {

    private static final Path EXAMPLES = Path.of("..", "..", "schema", "examples");

    @ParameterizedTest
    @CsvSource({
            "order-event.json, com.pavan.kafka.common.events.OrderEvent",
            "inventory-event.json, com.pavan.kafka.common.events.InventoryEvent",
            "payment-event.json, com.pavan.kafka.common.events.PaymentEvent",
            "fraud-alert.json, com.pavan.kafka.common.events.FraudAlert"
    })
    void javaReadsAndWritesTheSameKeys(String file, Class<?> type) throws Exception {
        String json = Files.readString(EXAMPLES.resolve(file));

        Object event = EventJson.read(json, type);
        String written = EventJson.write(event);

        assertThat(keys(written)).isEqualTo(keys(json));
    }

    @Test
    void readsGoOrderEvent() throws Exception {
        OrderEvent event = EventJson.read(Files.readString(EXAMPLES.resolve("order-event.json")), OrderEvent.class);

        assertThat(event.orderId()).isEqualTo("ORD-20261206-7c1e9a");
        assertThat(event.customerId()).isEqualTo("CUST-001");
        assertThat(event.totalAmount()).isEqualByComparingTo(new BigDecimal("598"));
        assertThat(event.isPending()).isTrue();
        assertThat(event.createdAt()).isEqualTo(Instant.parse("2026-12-06T15:30:00.123456789Z"));
    }

    @Test
    void writesTimestampsAsIsoStrings() {
        String json = EventJson.write(PaymentEvent.of(PaymentEvent.Type.PAYMENT_COMPLETED, "ORD-1", "CUST-1",
                BigDecimal.TEN, null));

        JsonNode node = EventJson.mapper().readTree(json);
        assertThat(node.get("occurred_at").isString()).isTrue();
        assertThat(node.get("type").asString()).isEqualTo("PAYMENT_COMPLETED");
    }

    @Test
    void ignoresUnknownFields() {
        InventoryEvent event = EventJson.read("{\"order_id\":\"ORD-1\",\"type\":\"STOCK_RESERVED\",\"new_field\":1}",
                InventoryEvent.class);
        assertThat(event.orderId()).isEqualTo("ORD-1");
    }

    private static Set<String> keys(String json) {
        Set<String> keys = new TreeSet<>();
        EventJson.mapper().readTree(json).propertyNames().forEach(keys::add);
        return keys;
    }

}
