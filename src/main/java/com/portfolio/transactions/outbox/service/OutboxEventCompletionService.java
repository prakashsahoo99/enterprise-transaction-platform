
package com.portfolio.transactions.outbox.service;

import com.portfolio.transactions.outbox.entity.OutboxEvent;
import com.portfolio.transactions.outbox.repository.OutboxEventRepository;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.UUID;

@Service
public class OutboxEventCompletionService {

    private final OutboxEventRepository repository;

    public OutboxEventCompletionService(
            OutboxEventRepository repository) {
        this.repository = repository;
    }

    @Transactional
    public void markPublished(UUID eventId, String workerId) {
        OutboxEvent event = repository.findById(eventId)
                .orElseThrow(() -> new IllegalStateException(
                        "Outbox event not found: " + eventId));

        if (event.getStatus() !=
                com.portfolio.transactions.outbox.enums.OutboxEventStatus.PROCESSING
                || !workerId.equals(event.getLockedBy())) {
            throw new IllegalStateException(
                    "Event is no longer owned by worker: " + eventId);
        }

        event.markPublished();
    }

    @Transactional
    public void scheduleRetry(
            UUID eventId,
            String workerId,
            String error,
            int maxAttempts,
            long delaySeconds) {

        OutboxEvent event = repository.findById(eventId)
                .orElseThrow(() -> new IllegalStateException(
                        "Outbox event not found: " + eventId));

        if (event.getStatus() !=
                com.portfolio.transactions.outbox.enums.OutboxEventStatus.PROCESSING
                || !workerId.equals(event.getLockedBy())) {
            throw new IllegalStateException(
                    "Event is no longer owned by worker: " + eventId);
        }

        event.scheduleRetry(error, maxAttempts, delaySeconds);
    }
}
