package com.portfolio.transactions.service;

import com.portfolio.transactions.api.CreateTransactionRequest;
import com.portfolio.transactions.domain.PaymentTransaction;
import com.portfolio.transactions.domain.TransactionStatus;
import com.portfolio.transactions.exception.IdempotencyConflictException;
import com.portfolio.transactions.repository.PaymentTransactionRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class TransactionServiceTest {

    @Mock
    private PaymentTransactionRepository repository;

    private TransactionService service;

    @BeforeEach
    void setUp() {
        service = new TransactionService(repository);
    }

    @Test
    void shouldCreateNewTransaction() {
        UUID id = UUID.randomUUID();
        PaymentTransaction saved = new PaymentTransaction(
                id, "key-001", "ORDER-1001", new BigDecimal("125.50"),
                "INR", TransactionStatus.ACCEPTED, Instant.now());

        when(repository.insertIfIdempotencyKeyIsNew(
                any(), eq("key-001"), eq("ORDER-1001"), any(),
                eq("INR"), eq("ACCEPTED"), any())).thenReturn(1);
        when(repository.findById(any(UUID.class))).thenReturn(Optional.of(saved));

        PaymentTransaction result = service.create(
                "key-001",
                new CreateTransactionRequest("ORDER-1001", new BigDecimal("125.50"), "INR"));

        assertEquals(id, result.getId());
        assertEquals(TransactionStatus.ACCEPTED, result.getStatus());
        verify(repository).insertIfIdempotencyKeyIsNew(
                any(), eq("key-001"), eq("ORDER-1001"), any(),
                eq("INR"), eq("ACCEPTED"), any());
    }

    @Test
    void shouldReturnExistingTransactionForIdenticalRetry() {
        PaymentTransaction existing = new PaymentTransaction(
                UUID.randomUUID(), "key-002", "ORDER-1002",
                new BigDecimal("50.00"), "INR",
                TransactionStatus.ACCEPTED, Instant.now());

        when(repository.insertIfIdempotencyKeyIsNew(
                any(), eq("key-002"), anyString(), any(),
                anyString(), anyString(), any())).thenReturn(0);
        when(repository.findByIdempotencyKey("key-002")).thenReturn(Optional.of(existing));

        PaymentTransaction result = service.create(
                "key-002",
                new CreateTransactionRequest("ORDER-1002", new BigDecimal("50.0"), "INR"));

        assertEquals(existing.getId(), result.getId());
    }

    @Test
    void shouldRejectSameKeyWithDifferentPayload() {
        PaymentTransaction existing = new PaymentTransaction(
                UUID.randomUUID(), "key-003", "ORDER-1003",
                new BigDecimal("50.00"), "INR",
                TransactionStatus.ACCEPTED, Instant.now());

        when(repository.insertIfIdempotencyKeyIsNew(
                any(), eq("key-003"), anyString(), any(),
                anyString(), anyString(), any())).thenReturn(0);
        when(repository.findByIdempotencyKey("key-003")).thenReturn(Optional.of(existing));

        assertThrows(IdempotencyConflictException.class, () ->
                service.create("key-003",
                        new CreateTransactionRequest("ORDER-OTHER",
                                new BigDecimal("50.00"), "INR")));
    }
}
