package com.portfolio.transactions.consumer.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.transactions.outbox.model.TransactionAcceptedEvent;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.concurrent.TimeUnit;

/**
 * Provides controlled replay of failed transaction events.
 * <p>
 * Events are replayed from the Dead Letter Topic to the original
 * transaction topic after an operator has investigated the failure.
 * <p>
 * The original event ID is preserved so that the consumer's
 * idempotency mechanism can prevent duplicate processing.
 */
@Service
public class DltReplayService {

    private static final Logger log =
            LoggerFactory.getLogger(DltReplayService.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String originalTopic;

    public DltReplayService(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            @Value("${app.kafka.topics.transaction-events}")
            String originalTopic) {

        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.originalTopic = originalTopic;
    }

    /**
     * Validates and republishes a failed event to the original topic.
     *
     * @param message original JSON payload retrieved from the DLT
     * @throws IllegalArgumentException if the payload is invalid
     * @throws IllegalStateException    if Kafka publishing fails
     */
    public void replay(String message) {

        final TransactionAcceptedEvent event;

        // Validate the DLT message before publishing it again.
        try {
            event = objectMapper.readValue(
                    message,
                    TransactionAcceptedEvent.class
            );
        } catch (JsonProcessingException exception) {

            log.error("Cannot replay invalid DLT message", exception);

            throw new IllegalArgumentException(
                    "Invalid transaction event in DLT",
                    exception
            );
        }

        // Preserve the transaction ID as the Kafka message key.
        // This also preserves partition affinity for the original topic.
        String messageKey = event.transactionId().toString();

        try {

            // Wait for the Kafka broker acknowledgement so that
            // the operator receives a clear success or failure result.
            kafkaTemplate.send(
                    originalTopic,
                    messageKey,
                    message
            ).get(10, TimeUnit.SECONDS);

            log.info(
                    "DLT event successfully replayed. Event ID: {}, Transaction ID: {}",
                    event.eventId(),
                    event.transactionId()
            );

        } catch (Exception exception) {

            log.error(
                    "Failed to replay DLT event. Event ID: {}",
                    event.eventId(),
                    exception
            );

            throw new IllegalStateException(
                    "Failed to publish DLT event for replay",
                    exception
            );
        }
    }
}
