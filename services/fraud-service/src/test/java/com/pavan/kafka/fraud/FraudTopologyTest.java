package com.pavan.kafka.fraud;

import static org.assertj.core.api.Assertions.assertThat;

import com.pavan.kafka.common.events.FraudAlert;
import com.pavan.kafka.common.events.OrderEvent;
import com.pavan.kafka.common.events.Topics;
import com.pavan.kafka.common.json.EventJson;
import io.micrometer.tracing.propagation.Propagator;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class FraudTopologyTest {

    private static final Instant T0 = Instant.parse("2026-12-06T12:00:00Z");
    private final FraudRules rules = new FraudRules(Duration.ofMinutes(1), Duration.ofSeconds(10), 3,
            new BigDecimal("1000"));

    private TopologyTestDriver driver;
    private TestInputTopic<String, String> orders;
    private TestOutputTopic<String, String> alerts;

    @BeforeEach
    void setUp() {
        StreamsBuilder builder = new StreamsBuilder();
        FraudTopology.build(builder, rules, Propagator.NOOP);
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "fraud-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        driver = new TopologyTestDriver(builder.build(), props);
        orders = driver.createInputTopic(Topics.ORDER_EVENTS, Serdes.String().serializer(), Serdes.String().serializer());
        alerts = driver.createOutputTopic(Topics.FRAUD_ALERTS, Serdes.String().deserializer(), Serdes.String().deserializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    void alertsOnceWhenOrderCountIsExceeded() {
        for (int i = 0; i < 6; i++) {
            send("CUST-001", "100", OrderEvent.PENDING, T0.plusSeconds(i));
        }

        List<org.apache.kafka.streams.KeyValue<String, String>> out = alerts.readKeyValuesToList();
        assertThat(out).hasSize(1);
        FraudAlert alert = EventJson.read(out.get(0).value, FraudAlert.class);
        assertThat(out.get(0).key).isEqualTo("CUST-001");
        assertThat(alert.rule()).isEqualTo(FraudAlert.Rule.ORDER_VELOCITY);
        assertThat(alert.orderCount()).isEqualTo(4);
        assertThat(alert.windowStart()).isEqualTo(T0);
        assertThat(alert.windowEnd()).isEqualTo(T0.plusSeconds(60));
    }

    @Test
    void alertsWhenAmountIsExceeded() {
        send("CUST-002", "600", OrderEvent.PENDING, T0);
        send("CUST-002", "600", OrderEvent.PENDING, T0.plusSeconds(5));

        FraudAlert alert = EventJson.read(alerts.readValue(), FraudAlert.class);
        assertThat(alert.rule()).isEqualTo(FraudAlert.Rule.AMOUNT_VELOCITY);
        assertThat(alert.totalAmount()).isEqualByComparingTo("1200");
    }

    @Test
    void countsEachCustomerAndWindowSeparately() {
        send("CUST-001", "100", OrderEvent.PENDING, T0);
        send("CUST-001", "100", OrderEvent.PENDING, T0.plusSeconds(1));
        send("CUST-002", "100", OrderEvent.PENDING, T0.plusSeconds(2));
        send("CUST-002", "100", OrderEvent.PENDING, T0.plusSeconds(3));
        // next window for CUST-001
        send("CUST-001", "100", OrderEvent.PENDING, T0.plusSeconds(61));
        send("CUST-001", "100", OrderEvent.PENDING, T0.plusSeconds(62));

        assertThat(alerts.isEmpty()).isTrue();
    }

    @Test
    void ignoresStatusUpdatesAndBadJson() {
        for (int i = 0; i < 5; i++) {
            send("CUST-003", "100", OrderEvent.CONFIRMED, T0.plusSeconds(i));
        }
        orders.pipeInput("ORD-x", "not json", T0);

        assertThat(alerts.isEmpty()).isTrue();
    }

    @Test
    void keepsTraceHeadersFromTheTriggeringOrder() {
        RecordHeaders headers = new RecordHeaders();
        headers.add("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
                .getBytes(StandardCharsets.UTF_8));
        for (int i = 0; i < 4; i++) {
            OrderEvent e = order("CUST-004", "100", OrderEvent.PENDING);
            orders.pipeInput(new TestRecord<>(e.orderId(), EventJson.write(e), headers, T0.plusSeconds(i)));
        }

        TestRecord<String, String> alert = alerts.readRecord();
        assertThat(alert.headers().lastHeader("traceparent")).isNotNull();
    }

    private void send(String customerId, String amount, String status, Instant at) {
        OrderEvent e = order(customerId, amount, status);
        orders.pipeInput(e.orderId(), EventJson.write(e), at);
    }

    private static OrderEvent order(String customerId, String amount, String status) {
        String orderId = "ORD-" + UUID.randomUUID();
        return new OrderEvent(UUID.randomUUID().toString(), orderId, customerId, "Test", "Biryani", 1,
                new BigDecimal(amount), new BigDecimal(amount), status, "Pune", "test", "", Instant.now());
    }
}
