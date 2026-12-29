
package com.portfolio.transactions.outbox.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.transactions.domain.PaymentTransaction;
import com.portfolio.transactions.outbox.entity.OutboxEvent;
import com.portfolio.transactions.outbox.model.TransactionAcceptedEvent;
import org.springframework.stereotype.Component;

import java.time.OffsetDateTime;
import java.util.UUID;

@Component
public class TransactionEventFactory {

    private final ObjectMapper objectMapper;

    public TransactionEventFactory(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public OutboxEvent createTransactionAcceptedEvent(
            PaymentTransaction transaction) {

        UUID eventId = UUID.randomUUID();

        TransactionAcceptedEvent event =
                new TransactionAcceptedEvent(
                        eventId,
                        transaction.getId(),
                        transaction.getReference(),
                        transaction.getAmount(),
                        transaction.getCurrency(),
                        transaction.getStatus().name(),
                        OffsetDateTime.now()
                );

        JsonNode payload = objectMapper.valueToTree(event);

        return new OutboxEvent(
                eventId,
                "PAYMENT_TRANSACTION",
                transaction.getId(),
                "TRANSACTION_ACCEPTED",
                payload
        );

    }
}
