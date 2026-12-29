package com.portfolio.transactions.api;

import com.portfolio.transactions.domain.PaymentTransaction;
import com.portfolio.transactions.domain.TransactionStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record TransactionResponse(
        UUID transactionId,
        String reference,
        BigDecimal amount,
        String currency,
        TransactionStatus status,
        Instant createdAt
) {
    public static TransactionResponse from(PaymentTransaction transaction) {
        return new TransactionResponse(
                transaction.getId(),
                transaction.getReference(),
                transaction.getAmount(),
                transaction.getCurrency(),
                transaction.getStatus(),
                transaction.getCreatedAt()
        );
    }
}
