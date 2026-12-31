
package com.portfolio.transactions.consumer.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.transactions.consumer.repository.DltEventRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Headers;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.KafkaHeaders;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DltEventPersistenceServiceTest {

    @Mock
    private DltEventRepository dltEventRepository;

    private DltEventPersistenceService persistenceService;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @BeforeEach
    void setUp() {
        persistenceService = new DltEventPersistenceService(
                dltEventRepository,
                objectMapper
        );
    }

    @Test
    void shouldPersistValidFailedEventWithOriginalKafkaMetadata() {

        UUID eventId = UUID.randomUUID();
        UUID transactionId = UUID.randomUUID();

        String payload = """
                {
                  "eventId": "%s",
                  "eventType": "TRANSACTION_ACCEPTED",
                  "transactionId": "%s"
                }
                """.formatted(eventId, transactionId);

        ConsumerRecord<String, String> record =
                createDltRecord(payload, 1, 25L);

        when(dltEventRepository.insertIfNotExists(
                any(UUID.class),
                eq(eventId),
                eq("TRANSACTION_ACCEPTED"),
                eq(transactionId),
                eq(payload),
                eq("transaction-events"),
                eq(1),
                eq(25L),
                eq("Processing failed"),
                any()
        )).thenReturn(1);

        persistenceService.persist(record);

        // Verify that the valid event details and original Kafka
        // metadata are passed to the repository.
        verify(dltEventRepository).insertIfNotExists(
                any(UUID.class),
                eq(eventId),
                eq("TRANSACTION_ACCEPTED"),
                eq(transactionId),
                eq(payload),
                eq("transaction-events"),
                eq(1),
                eq(25L),
                eq("Processing failed"),
                any()
        );
    }

    @Test
    void shouldPersistMalformedJsonWithoutEventDetails() {

        String payload = "{ invalid-json-payload";

        ConsumerRecord<String, String> record =
                createDltRecord(payload, 2, 40L);

        when(dltEventRepository.insertIfNotExists(
                any(UUID.class),
                isNull(),
                isNull(),
                isNull(),
                eq(payload),
                eq("transaction-events"),
                eq(2),
                eq(40L),
                eq("Processing failed"),
                any()
        )).thenReturn(1);

        persistenceService.persist(record);

        // Malformed JSON must not prevent the original payload
        // and failure metadata from being stored.
        verify(dltEventRepository).insertIfNotExists(
                any(UUID.class),
                isNull(),
                isNull(),
                isNull(),
                eq(payload),
                eq("transaction-events"),
                eq(2),
                eq(40L),
                eq("Processing failed"),
                any()
        );
    }

    /**
     * Creates a DLT record with the original Kafka metadata headers.
     * Numeric headers use the binary representation used by Spring Kafka.
     */
    private ConsumerRecord<String, String> createDltRecord(
            String payload,
            int originalPartition,
            long originalOffset) {

        ConsumerRecord<String, String> record =
                new ConsumerRecord<>(
                        "transaction-events.DLT",
                        0,
                        100L,
                        "transaction-key",
                        payload
                );

        Headers headers = record.headers();

        headers.add(
                KafkaHeaders.DLT_ORIGINAL_TOPIC,
                "transaction-events".getBytes(StandardCharsets.UTF_8)
        );

        headers.add(
                KafkaHeaders.DLT_ORIGINAL_PARTITION,
                ByteBuffer.allocate(Integer.BYTES)
                        .putInt(originalPartition)
                        .array()
        );

        headers.add(
                KafkaHeaders.DLT_ORIGINAL_OFFSET,
                ByteBuffer.allocate(Long.BYTES)
                        .putLong(originalOffset)
                        .array()
        );

        headers.add(
                KafkaHeaders.DLT_EXCEPTION_MESSAGE,
                "Processing failed".getBytes(StandardCharsets.UTF_8)
        );

        return record;
    }
}
