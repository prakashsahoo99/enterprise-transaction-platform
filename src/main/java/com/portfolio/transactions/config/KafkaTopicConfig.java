
package com.portfolio.transactions.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    public static final String TRANSACTION_EVENTS =
            "transaction-events";

    @Bean
    public NewTopic transactionEventsTopic() {
        return TopicBuilder.name(TRANSACTION_EVENTS)
                .partitions(3)
                .replicas(1)
                .build();
    }
    @Bean
    public NewTopic transactionEventsDltTopic() {
        return TopicBuilder.name("transaction-events.DLT")
                .partitions(3)
                .replicas(1)
                .build();
    }
}
