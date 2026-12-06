package com.pavan.kafka.fraud;

import io.micrometer.tracing.propagation.Propagator;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@Configuration
@EnableKafkaStreams
@EnableConfigurationProperties(FraudRules.class)
public class FraudConfig {

    @Bean
    KStream<String, String> fraudAlerts(StreamsBuilder builder, FraudRules rules, Propagator propagator) {
        return FraudTopology.build(builder, rules, propagator);
    }
}
