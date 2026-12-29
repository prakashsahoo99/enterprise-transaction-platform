
package com.portfolio.transactions.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.UUID;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
class TransactionIntegrationTest {

    private static final String API_URL =
            "/api/v1/transactions";

    @Container
    static final PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>("postgres:16")
                    .withDatabaseName("transaction_test")
                    .withUsername("test_user")
                    .withPassword("test_password");

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",
                postgres::getJdbcUrl);

        registry.add("spring.datasource.username",
                postgres::getUsername);

        registry.add("spring.datasource.password",
                postgres::getPassword);

        registry.add("spring.datasource.driver-class-name",
                postgres::getDriverClassName);
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void shouldCreateTransaction() throws Exception {

        String idempotencyKey = UUID.randomUUID().toString();

        String request = """
                {
                    "reference": "ORDER-20001",
                    "amount": 1250.50,
                    "currency": "INR"
                }
                """;

        mockMvc.perform(post(API_URL)
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(request))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.transactionId").exists())
                .andExpect(jsonPath("$.reference")
                        .value("ORDER-20001"))
                .andExpect(jsonPath("$.amount")
                        .value(1250.50))
                .andExpect(jsonPath("$.currency")
                        .value("INR"))
                .andExpect(jsonPath("$.status")
                        .value("ACCEPTED"));
    }

    @Test
    void shouldReturnExistingTransactionForIdenticalRequest()
            throws Exception {

        String idempotencyKey = UUID.randomUUID().toString();

        String request = """
                {
                    "reference": "ORDER-20002",
                    "amount": 500.00,
                    "currency": "INR"
                }
                """;

        String firstResponse = mockMvc.perform(post(API_URL)
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(request))
                .andExpect(status().isCreated())
                .andReturn()
                .getResponse()
                .getContentAsString();

        String secondResponse = mockMvc.perform(post(API_URL)
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(request))
                .andExpect(status().isCreated())
                .andReturn()
                .getResponse()
                .getContentAsString();

        JsonNode first = objectMapper.readTree(firstResponse);
        JsonNode second = objectMapper.readTree(secondResponse);

        assertEquals(
                first.get("transactionId").asText(),
                second.get("transactionId").asText()
        );
    }

    @Test
    void shouldRejectSameKeyWithDifferentPayload()
            throws Exception {

        String idempotencyKey = UUID.randomUUID().toString();

        String firstRequest = """
                {
                    "reference": "ORDER-20003",
                    "amount": 500.00,
                    "currency": "INR"
                }
                """;

        String secondRequest = """
                {
                    "reference": "ORDER-20003",
                    "amount": 900.00,
                    "currency": "INR"
                }
                """;

        mockMvc.perform(post(API_URL)
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(firstRequest))
                .andExpect(status().isCreated());

        mockMvc.perform(post(API_URL)
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(secondRequest))
                .andExpect(status().isConflict());
    }

    @Test
    void shouldRetrieveExistingTransaction() throws Exception {

        String idempotencyKey = UUID.randomUUID().toString();

        String request = """
                {
                    "reference": "ORDER-20004",
                    "amount": 750.00,
                    "currency": "INR"
                }
                """;

        String response = mockMvc.perform(post(API_URL)
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(request))
                .andExpect(status().isCreated())
                .andReturn()
                .getResponse()
                .getContentAsString();

        String transactionId = objectMapper.readTree(response)
                .get("transactionId")
                .asText();

        mockMvc.perform(get(API_URL + "/" + transactionId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.transactionId")
                        .value(transactionId))
                .andExpect(jsonPath("$.reference")
                        .value("ORDER-20004"));
    }

    @Test
    void shouldReturnNotFoundForUnknownTransaction()
            throws Exception {

        mockMvc.perform(get(API_URL + "/" + UUID.randomUUID()))
                .andExpect(status().isNotFound());
    }

    @Test
    void shouldRejectInvalidTransactionRequest()
            throws Exception {

        String invalidRequest = """
                {
                    "reference": "",
                    "amount": -100.00,
                    "currency": "INVALID"
                }
                """;

        mockMvc.perform(post(API_URL)
                        .header("Idempotency-Key",
                                UUID.randomUUID().toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(invalidRequest))
                .andExpect(status().isBadRequest());
    }

    @Test
    void shouldHandleConcurrentDuplicateRequests()
            throws Exception {

        String idempotencyKey = UUID.randomUUID().toString();

        String request = """
                {
                    "reference": "ORDER-CONCURRENT-001",
                    "amount": 1500.00,
                    "currency": "INR"
                }
                """;

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);

        try {
            Callable<String> task = () -> {
                ready.countDown();

                if (!start.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException(
                            "Concurrent test start timed out");
                }

                return mockMvc.perform(post(API_URL)
                                .header("Idempotency-Key", idempotencyKey)
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(request))
                        .andExpect(status().isCreated())
                        .andReturn()
                        .getResponse()
                        .getContentAsString();
            };

            Future<String> firstFuture = executor.submit(task);
            Future<String> secondFuture = executor.submit(task);

            assertTrue(ready.await(10, TimeUnit.SECONDS));

            start.countDown();

            JsonNode first = objectMapper.readTree(
                    firstFuture.get(30, TimeUnit.SECONDS));

            JsonNode second = objectMapper.readTree(
                    secondFuture.get(30, TimeUnit.SECONDS));

            assertEquals(
                    first.get("transactionId").asText(),
                    second.get("transactionId").asText()
            );

        } finally {
            start.countDown();
            executor.shutdownNow();
        }
    }
}
