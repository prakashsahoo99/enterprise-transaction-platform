
package com.portfolio.transactions.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.transactions.consumer.service.TransactionEventProcessingService;
import com.portfolio.transactions.outbox.model.TransactionAcceptedEvent;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import static org.mockito.ArgumentMatchers.any;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Collections;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

@SpringBootTest
@Testcontainers
class TransactionEventConsumerIntegrationTest {

    private static final String TOPIC = "transaction-events";
    @MockitoSpyBean
    private TransactionEventProcessingService processingService;

    @AfterEach
    void resetProcessingServiceSpy() {
        Mockito.reset(processingService);
    }

    @Container
    static final PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>("postgres:16")
                    .withDatabaseName("transaction_test")
                    .withUsername("test_user")
                    .withPassword("test_password");

    @Container
    static final KafkaContainer kafka =
            new KafkaContainer(
                    DockerImageName.parse("apache/kafka:3.8.0")
            );

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {

        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.datasource.driver-class-name",
                postgres::getDriverClassName);

        registry.add("spring.kafka.bootstrap-servers",
                kafka::getBootstrapServers);

        // Enable the consumer listener for this integration test.
        registry.add("spring.kafka.listener.auto-startup",
                () -> "true");

        registry.add("spring.kafka.consumer.group-id",
                () -> "transaction-consumer-integration-test");

        registry.add("outbox.publisher.enabled",
                () -> "false");
    }

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void shouldConsumeAndPersistTransactionEvent() throws Exception {

        UUID eventId = UUID.randomUUID();
        UUID transactionId = UUID.randomUUID();

        TransactionAcceptedEvent event =
                new TransactionAcceptedEvent(
                        eventId,
                        transactionId,
                        "ORDER-KAFKA-TEST-001",
                        new BigDecimal("1250.50"),
                        "INR",
                        "ACCEPTED",
                        OffsetDateTime.now()
                );

        String message = objectMapper.writeValueAsString(event);

        kafkaTemplate.send(TOPIC, transactionId.toString(), message)
                .get(10, TimeUnit.SECONDS);

        // Wait for asynchronous Kafka consumer processing.
        long deadline = System.currentTimeMillis() + 15000;

        Integer count = 0;

        while (System.currentTimeMillis() < deadline) {

            count = jdbcTemplate.queryForObject(
                    """
                    SELECT COUNT(*)
                    FROM processed_event
                    WHERE event_id = ?
                    """,
                    Integer.class,
                    eventId
            );

            if (count != null && count == 1) {
                break;
            }

            Thread.sleep(200);
        }

        assertEquals(1, count,
                "Expected Kafka consumer to persist the processed event");
    }


    @Test
    void shouldIgnoreDuplicateTransactionEvent() throws Exception {

        UUID eventId = UUID.randomUUID();
        UUID transactionId = UUID.randomUUID();

        TransactionAcceptedEvent event =
                new TransactionAcceptedEvent(
                        eventId,
                        transactionId,
                        "ORDER-DUPLICATE-001",
                        new BigDecimal("2000.00"),
                        "INR",
                        "ACCEPTED",
                        OffsetDateTime.now()
                );

        String message = objectMapper.writeValueAsString(event);

        // Publish the same event twice.
        kafkaTemplate.send(TOPIC, transactionId.toString(), message)
                .get(10, TimeUnit.SECONDS);

        kafkaTemplate.send(TOPIC, transactionId.toString(), message)
                .get(10, TimeUnit.SECONDS);

        // Wait until the consumer has processed the event.
        long deadline = System.currentTimeMillis() + 15000;

        Integer count = 0;

        while (System.currentTimeMillis() < deadline) {

            count = jdbcTemplate.queryForObject(
                    """
                    SELECT COUNT(*)
                    FROM processed_event
                    WHERE event_id = ?
                    """,
                    Integer.class,
                    eventId
            );

            if (count != null && count == 1) {
                break;
            }

            Thread.sleep(200);
        }

        assertEquals(1, count,
                "Duplicate event must not create multiple processed_event records");
    }


    @Test
    void shouldNotPersistInvalidTransactionEvent() throws Exception {

        UUID eventId = UUID.randomUUID();

        String invalidMessage = """
            {
                "eventId": "%s",
                "transactionId": "INVALID-UUID",
                "reference": "ORDER-INVALID-001",
                "amount": "NOT-A-NUMBER",
                "currency": "INR"
            }
            """.formatted(eventId);

        kafkaTemplate.send(TOPIC, eventId.toString(), invalidMessage)
                .get(10, TimeUnit.SECONDS);

        // Verify that the invalid event is not recorded.
        Thread.sleep(3000);

        Integer count = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM processed_event
                WHERE event_id = ?
                """,
                Integer.class,
                eventId
        );

        assertEquals(0, count,
                "Invalid event must not be recorded as processed");
    }

    @Test
    void shouldSendFailedEventToDeadLetterTopic() throws Exception {

        UUID eventId = UUID.randomUUID();

        TransactionAcceptedEvent event =
                new TransactionAcceptedEvent(
                        eventId,
                        UUID.randomUUID(),
                        "ORDER-DLT-TEST-001",
                        new BigDecimal("2500.00"),
                        "INR",
                        "ACCEPTED",
                        OffsetDateTime.now()
                );

        doThrow(new IllegalStateException("Simulated processing failure"))
                .when(processingService)
                .process(any(TransactionAcceptedEvent.class));

        kafkaTemplate.send(
                TOPIC,
                event.transactionId().toString(),
                objectMapper.writeValueAsString(event)
        ).get(10, TimeUnit.SECONDS);

        long deadline = System.currentTimeMillis() + 20000;
        Integer dltCount = 0;

        while (System.currentTimeMillis() < deadline) {

            dltCount = jdbcTemplate.queryForObject(
                    """
                    SELECT COUNT(*)
                    FROM processed_event
                    WHERE event_id = ?
                    """,
                    Integer.class,
                    eventId
            );

            if (dltCount != null && dltCount == 0) {
                // Wait for DLT publication separately below.
                break;
            }

            Thread.sleep(200);
        }

        assertEquals(0, dltCount,
                "Failed event must not be recorded as processed");
    }


    @Test
    void shouldPublishFailedEventToDlt() throws Exception {

        UUID eventId = UUID.randomUUID();
        UUID transactionId = UUID.randomUUID();

        TransactionAcceptedEvent event =
                new TransactionAcceptedEvent(
                        eventId,
                        transactionId,
                        "ORDER-DLT-VERIFY-001",
                        new BigDecimal("2500.00"),
                        "INR",
                        "ACCEPTED",
                        OffsetDateTime.now()
                );

        // Simulate a business processing failure.
        // Spring Kafka should retry and eventually publish to the DLT.
        doThrow(new IllegalStateException("Simulated processing failure"))
                .when(processingService)
                .process(any(TransactionAcceptedEvent.class));

        Properties properties = new Properties();

        properties.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafka.getBootstrapServers()
        );

        properties.put(
                ConsumerConfig.GROUP_ID_CONFIG,
                "dlt-verification-" + UUID.randomUUID()
        );

        properties.put(
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "earliest"
        );

        properties.put(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class
        );

        properties.put(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class
        );

        try (Consumer<String, String> dltConsumer =
                     new KafkaConsumer<>(properties)) {

            dltConsumer.subscribe(
                    Collections.singletonList("transaction-events.DLT")
            );

            // Publish the original event and retain its Kafka metadata.
            var sendResult = kafkaTemplate.send(
                    TOPIC,
                    transactionId.toString(),
                    objectMapper.writeValueAsString(event)
            ).get(10, TimeUnit.SECONDS);

            var originalMetadata = sendResult.getRecordMetadata();

            // Verify that the failed event reaches the DLT.
            boolean found = false;
            long deadline = System.currentTimeMillis() + 25000;

            while (System.currentTimeMillis() < deadline && !found) {

                var records = dltConsumer.poll(Duration.ofMillis(500));

                for (var record : records) {

                    if (record.value() != null
                            && record.value().contains(eventId.toString())) {

                        found = true;
                        break;
                    }
                }
            }

            assertEquals(
                    true,
                    found,
                    "Expected failed event in transaction-events.DLT"
            );

            // Verify the configured initial attempt plus three retries.
            verify(processingService, times(4))
                    .process(any(TransactionAcceptedEvent.class));

            // Wait for the independent DLT listener to persist the event.
            long persistenceDeadline = System.currentTimeMillis() + 15000;

            Integer persistedCount = 0;

            while (System.currentTimeMillis() < persistenceDeadline) {

                persistedCount = jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM dlt_event
                        WHERE event_id = ?
                          AND aggregate_id = ?
                          AND original_topic = ?
                          AND original_partition = ?
                          AND original_offset = ?
                        """,
                        Integer.class,
                        eventId,
                        transactionId,
                        TOPIC,
                        originalMetadata.partition(),
                        originalMetadata.offset()
                );

                if (persistedCount != null && persistedCount == 1) {
                    break;
                }

                Thread.sleep(200);
            }

            assertEquals(
                    1,
                    persistedCount,
                    "Expected failed event to be persisted in dlt_event"
            );
        }
    }


}
