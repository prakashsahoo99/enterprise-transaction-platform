
package com.portfolio.transactions.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.transactions.consumer.service.TransactionEventProcessingService;
import com.portfolio.transactions.outbox.model.TransactionAcceptedEvent;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class TransactionEventConsumer {

    private static final Logger log =
            LoggerFactory.getLogger(TransactionEventConsumer.class);

    private final ObjectMapper objectMapper;
    private final TransactionEventProcessingService processingService;

    public TransactionEventConsumer(
            ObjectMapper objectMapper,
            TransactionEventProcessingService processingService) {

        this.objectMapper = objectMapper;
        this.processingService = processingService;
    }

    @KafkaListener(
            topics = "transaction-events",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consume(String message) {

        try {
            TransactionAcceptedEvent event =
                    objectMapper.readValue(
                            message,
                            TransactionAcceptedEvent.class
                    );

            processingService.process(event);

        } catch (Exception exception) {
            log.error(
                    "Failed to consume transaction event: {}",
                    message,
                    exception
            );

            throw new IllegalStateException(
                    "Transaction event processing failed",
                    exception
            );
        }
    }
}
