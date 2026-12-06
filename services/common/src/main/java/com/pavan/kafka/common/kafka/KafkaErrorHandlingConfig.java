package com.pavan.kafka.common.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.util.backoff.ExponentialBackOff;
import tools.jackson.core.JacksonException;

/**
 * What a listener does when handling a message throws.
 *
 * <ul>
 *   <li>Temporary problems (database down, an event that arrived before the one it
 *       depends on) are retried with exponential backoff: 0.5s, 1s, 2s ... up to ~30s in total.</li>
 *   <li>If it still fails, or the message can never work (bad JSON), it goes to a
 *       dead-letter topic ({@code <topic>-dlt}) so the partition is not blocked and
 *       someone can inspect and replay it.</li>
 * </ul>
 */
@Configuration
@EnableScheduling
public class KafkaErrorHandlingConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorHandlingConfig.class);

    @Bean
    public CommonErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template) {
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new org.apache.kafka.common.TopicPartition(record.topic() + "-dlt", -1));
        var backOff = new ExponentialBackOff(500, 2.0);
        backOff.setMaxElapsedTime(30_000);
        var handler = new DefaultErrorHandler((record, ex) -> {
            log.error("Sending {}-{}@{} to dead-letter topic: {}", record.topic(), record.partition(),
                    record.offset(), ex.getMessage());
            recoverer.accept(record, ex);
        }, backOff);
        handler.addNotRetryableExceptions(JacksonException.class, IllegalArgumentException.class);
        return handler;
    }
}
