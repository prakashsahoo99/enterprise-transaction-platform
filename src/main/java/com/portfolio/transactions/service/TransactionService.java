
package com.portfolio.transactions.service;

import com.portfolio.transactions.api.CreateTransactionRequest;
import com.portfolio.transactions.domain.PaymentTransaction;
import com.portfolio.transactions.domain.TransactionStatus;
import com.portfolio.transactions.exception.IdempotencyConflictException;
import com.portfolio.transactions.exception.TransactionNotFoundException;
import com.portfolio.transactions.repository.PaymentTransactionRepository;
import com.portfolio.transactions.outbox.entity.OutboxEvent;
import com.portfolio.transactions.outbox.repository.OutboxEventRepository;
import com.portfolio.transactions.outbox.service.TransactionEventFactory;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Service
public class TransactionService {

    private final PaymentTransactionRepository repository;
    private final OutboxEventRepository outboxEventRepository;
    private final TransactionEventFactory transactionEventFactory;

    public TransactionService(
            PaymentTransactionRepository repository,
            OutboxEventRepository outboxEventRepository,
            TransactionEventFactory transactionEventFactory) {

        this.repository = repository;
        this.outboxEventRepository = outboxEventRepository;
        this.transactionEventFactory = transactionEventFactory;
    }

    @Transactional
    public PaymentTransaction create(
            String idempotencyKey,
            CreateTransactionRequest request) {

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

            PaymentTransaction transaction = repository.findById(transactionId)
                    .orElseThrow(() -> new IllegalStateException(
                            "Inserted transaction could not be read: "
                                    + transactionId));

            // Create outbox event for newly accepted transaction.
            OutboxEvent event =
                    transactionEventFactory
                            .createTransactionAcceptedEvent(transaction);

            // Save event in the same database transaction.
            outboxEventRepository.save(event);

            return transaction;
        }

        // Existing idempotency handling remains unchanged.
        PaymentTransaction existing =
                repository.findByIdempotencyKey(idempotencyKey)
                        .orElseThrow(() -> new IllegalStateException(
                                "Idempotency conflict occurred but "
                                        + "existing transaction was not found"));

        if (!sameBusinessRequest(existing, request)) {
            throw new IdempotencyConflictException(
                    "This Idempotency-Key has already been used "
                            + "with a different request");
        }

        // Same request retry: return original transaction.
        return existing;
    }

    @Transactional(readOnly = true)
    public PaymentTransaction getById(UUID transactionId) {
        return repository.findById(transactionId)
                .orElseThrow(() ->
                        new TransactionNotFoundException(transactionId));
    }

    private boolean sameBusinessRequest(
            PaymentTransaction existing,
            CreateTransactionRequest request) {

        return existing.getReference().equals(request.reference())
                && existing.getAmount().compareTo(request.amount()) == 0
                && existing.getCurrency().equals(request.currency());
    }
}
