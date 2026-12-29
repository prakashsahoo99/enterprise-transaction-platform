
package com.portfolio.transactions.outbox.service;

import com.portfolio.transactions.outbox.entity.OutboxEvent;
import com.portfolio.transactions.outbox.repository.OutboxEventRepository;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.List;

@Service
public class OutboxEventClaimService {

    private final OutboxEventRepository repository;

    public OutboxEventClaimService(OutboxEventRepository repository) {
        this.repository = repository;
    }

    @Transactional
    public List<OutboxEvent> claimEvents(
            String workerId,
            int batchSize,
            int leaseDurationSeconds) {

        OffsetDateTime now = OffsetDateTime.now();

        List<OutboxEvent> events =
                repository.findEventsToClaim(now, batchSize);

        OffsetDateTime leaseExpiry =
                now.plusSeconds(leaseDurationSeconds);

        events.forEach(event -> event.claim(workerId, leaseExpiry));

        // JPA dirty checking persists the status and lease updates
        // when this transaction commits.
        return events;
    }

    @Transactional
    public int recoverExpiredEvents() {
        return repository.recoverExpiredEvents(
                OffsetDateTime.now()
        );
    }
}
