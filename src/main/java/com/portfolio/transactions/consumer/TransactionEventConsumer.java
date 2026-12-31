
package com.portfolio.transactions.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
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

        TransactionAcceptedEvent event;

        try {
            event = objectMapper.readValue(
                    message,
                    TransactionAcceptedEvent.class
            );

        } catch (JsonProcessingException exception) {

            log.error("Invalid transaction event JSON: {}", message, exception);

            throw new IllegalArgumentException(
                    "Invalid transaction event JSON",
                    exception
            );
        }

        log.info(
                "Received transaction event: eventId={}, transactionId={}",
                event.eventId(),
                event.transactionId()
        );

        // Let processing exceptions propagate to Spring Kafka.
        // Spring Kafka will apply the configured retry policy.
        processingService.process(event);

        log.info(
                "Successfully processed transaction event: eventId={}",
                event.eventId()
        );
    }
}
