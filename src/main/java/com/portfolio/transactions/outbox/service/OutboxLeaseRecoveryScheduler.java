package com.portfolio.transactions.outbox.service;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class OutboxLeaseRecoveryScheduler {

    private final OutboxEventClaimService claimService;

    public OutboxLeaseRecoveryScheduler(
            OutboxEventClaimService claimService) {
        this.claimService = claimService;
    }

    @Scheduled(fixedDelayString = "${outbox.recovery-delay-ms:30000}")
    public void recoverExpiredEvents() {
        claimService.recoverExpiredEvents();
    }
}