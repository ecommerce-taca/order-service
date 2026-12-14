package com.taca.order.integration;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class OrderKafkaErrorConfig {
    @Bean
    CommonErrorHandler orderKafkaErrorHandler() {
        // Keep the partition behind a failed event until reconciliation is possible.
        // Operators must watch consumer lag; poison events need an explicit DLT workflow.
        return new DefaultErrorHandler(new FixedBackOff(5000L, FixedBackOff.UNLIMITED_ATTEMPTS));
    }
}
