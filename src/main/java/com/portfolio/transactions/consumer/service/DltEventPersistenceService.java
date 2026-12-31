package com.portfolio.transactions.consumer.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.transactions.consumer.repository.DltEventRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

/**
 * Persists failed Kafka messages received from the Dead Letter Topic.
 * <p>
 * The original Kafka topic, partition and offset are used as the
 * unique identity of a failed message.
 */
@Service
public class DltEventPersistenceService {

    private final DltEventRepository dltEventRepository;
    private final ObjectMapper objectMapper;

    public DltEventPersistenceService(
            DltEventRepository dltEventRepository,
            ObjectMapper objectMapper) {
        this.dltEventRepository = dltEventRepository;
        this.objectMapper = objectMapper;
    }

    /**
     * Extracts message details and stores the failed event.
     * <p>
     * Malformed JSON is still persisted. In that case, event-specific
     * fields remain null while the original payload is preserved.
     */
    @Transactional
    public void persist(ConsumerRecord<String, String> record) {

        String payload = record.value();

        // Read the original Kafka metadata added by DeadLetterPublishingRecoverer.
        String originalTopic = readStringHeader(
                record, KafkaHeaders.DLT_ORIGINAL_TOPIC);

        Integer originalPartition = readIntegerHeader(
                record, KafkaHeaders.DLT_ORIGINAL_PARTITION);

        Long originalOffset = readLongHeader(
                record, KafkaHeaders.DLT_ORIGINAL_OFFSET);

        // Original metadata is required for reliable duplicate detection.
        if (originalTopic == null
                || originalPartition == null
                || originalOffset == null) {
            throw new IllegalArgumentException(
                    "Original Kafka metadata is missing from DLT message");
        }

        // Read the exception message recorded by Spring Kafka.
        String failureReason = readStringHeader(
                record, KafkaHeaders.DLT_EXCEPTION_MESSAGE);

        if (failureReason == null || failureReason.isBlank()) {
            failureReason = "Unknown processing failure";
        }

        UUID eventId = null;
        UUID aggregateId = null;
        String eventType = null;

        // Extract event details when the payload contains valid JSON.
        try {
            JsonNode root = objectMapper.readTree(payload);

            eventId = parseUuid(root.path("eventId").asText(null));

            // transactionId identifies the transaction aggregate.
            aggregateId = parseUuid(
                    root.path("transactionId").asText(null));

            eventType = root.path("eventType").asText(null);

        } catch (Exception exception) {
            // Keep the raw payload even when JSON parsing fails.
            // This is important for investigating malformed messages.
        }

        // The database unique constraint and ON CONFLICT clause
        // ensure that the same original Kafka record is stored only once.
        int inserted = dltEventRepository.insertIfNotExists(
                UUID.randomUUID(),
                eventId,
                eventType,
                aggregateId,
                payload,
                originalTopic,
                originalPartition,
                originalOffset,
                failureReason,
                OffsetDateTime.now(ZoneOffset.UTC)
        );

        if (inserted == 1) {
            // A new failed event was successfully recorded.
        } else {
            // This original Kafka record was already recorded.
        }
    }

    private UUID parseUuid(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }

        try {
            return UUID.fromString(value);
        } catch (IllegalArgumentException exception) {
            return null;
        }
    }

    private String readStringHeader(
            ConsumerRecord<String, String> record,
            String headerName) {

        Header header = record.headers().lastHeader(headerName);

        if (header == null || header.value() == null) {
            return null;
        }

        return new String(header.value(), StandardCharsets.UTF_8);
    }

    private Integer readIntegerHeader(
            ConsumerRecord<String, String> record,
            String headerName) {

        byte[] value = readHeaderBytes(record, headerName);

        if (value == null) {
            return null;
        }

        // Spring Kafka stores numeric DLT metadata in binary form.
        if (value.length == Integer.BYTES) {
            return ByteBuffer.wrap(value).getInt();
        }

        // Fallback for headers represented as readable text.
        try {
            return Integer.parseInt(
                    new String(value, StandardCharsets.UTF_8));
        } catch (NumberFormatException exception) {
            return null;
        }
    }

    private Long readLongHeader(
            ConsumerRecord<String, String> record,
            String headerName) {

        byte[] value = readHeaderBytes(record, headerName);

        if (value == null) {
            return null;
        }

        if (value.length == Long.BYTES) {
            return ByteBuffer.wrap(value).getLong();
        }

        try {
            return Long.parseLong(
                    new String(value, StandardCharsets.UTF_8));
        } catch (NumberFormatException exception) {
            return null;
        }
    }

    private byte[] readHeaderBytes(
            ConsumerRecord<String, String> record,
            String headerName) {

        Header header = record.headers().lastHeader(headerName);

        return header != null ? header.value() : null;
    }
}
