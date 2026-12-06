package com.pavan.kafka.payment;

import java.math.BigDecimal;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class PaymentConfig {

    @Bean
    PaymentPolicy paymentPolicy(@Value("${payment.card-limit:1500}") BigDecimal cardLimit,
            @Value("${payment.random-decline-rate:0.05}") double randomDeclineRate) {
        return new PaymentPolicy(cardLimit, randomDeclineRate, () -> ThreadLocalRandom.current().nextDouble());
    }
}
