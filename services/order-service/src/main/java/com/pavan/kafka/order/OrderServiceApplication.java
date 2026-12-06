package com.pavan.kafka.order;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

/** Scans com.pavan.kafka so the shared outbox, inbox and Kafka error handling are picked up. */
@SpringBootApplication(scanBasePackages = "com.pavan.kafka")
@EntityScan("com.pavan.kafka")
@EnableJpaRepositories("com.pavan.kafka")
public class OrderServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderServiceApplication.class, args);
    }
}
