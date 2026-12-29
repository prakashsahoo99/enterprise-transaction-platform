package com.portfolio.transactions.service;

import com.portfolio.transactions.api.CreateTransactionRequest;
import com.portfolio.transactions.domain.PaymentTransaction;
import com.portfolio.transactions.domain.TransactionStatus;
import com.portfolio.transactions.exception.IdempotencyConflictException;
import com.portfolio.transactions.exception.TransactionNotFoundException;
import com.portfolio.transactions.repository.PaymentTransactionRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Service
public class TransactionService {

    private final PaymentTransactionRepository repository;

    public TransactionService(PaymentTransactionRepository repository) {
        this.repository = repository;
    }

    @Transactional
    public PaymentTransaction create(String idempotencyKey, CreateTransactionRequest request) {
        UUID transactionId = UUID.randomUUID();
        Instant createdAt = Instant.now();

        int inserted = repository.insertIfIdempotencyKeyIsNew(
                transactionId,
                idempotencyKey,
                request.reference(),
                request.amount(),
                request.currency(),
                TransactionStatus.ACCEPTED.name(),
                createdAt
        );

        if (inserted == 1) {
            return repository.findById(transactionId)
                    .orElseThrow(() -> new IllegalStateException(
                            "Inserted transaction could not be read: " + transactionId));
        }

        PaymentTransaction existing = repository.findByIdempotencyKey(idempotencyKey)
                .orElseThrow(() -> new IllegalStateException(
                        "Idempotency conflict occurred but existing transaction was not found"));

        if (!sameBusinessRequest(existing, request)) {
            throw new IdempotencyConflictException(
                    "This Idempotency-Key has already been used with a different request");
        }

        // A retry of the same request returns the original transaction.
        return existing;
    }

    @Transactional(readOnly = true)
    public PaymentTransaction getById(UUID transactionId) {
        return repository.findById(transactionId)
                .orElseThrow(() -> new TransactionNotFoundException(transactionId));
    }

    private boolean sameBusinessRequest(PaymentTransaction existing,
                                        CreateTransactionRequest request) {
        return existing.getReference().equals(request.reference())
                && existing.getAmount().compareTo(request.amount()) == 0
                && existing.getCurrency().equals(request.currency());
    }
}
