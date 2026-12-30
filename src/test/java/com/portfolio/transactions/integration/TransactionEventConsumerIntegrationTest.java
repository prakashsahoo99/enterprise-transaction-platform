
package com.portfolio.transactions.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.transactions.outbox.model.TransactionAcceptedEvent;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

@SpringBootTest
@Testcontainers
class TransactionEventConsumerIntegrationTest {

    private static final String TOPIC = "transaction-events";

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

}
