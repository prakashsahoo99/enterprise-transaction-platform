
package com.portfolio.transactions.outbox.model;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.UUID;

public record TransactionAcceptedEvent(
        UUID eventId,
        UUID transactionId,
        String reference,
        BigDecimal amount,
        String currency,
        String status,
        OffsetDateTime occurredAt
) {
}
