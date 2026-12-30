package com.portfolio.transactions.consumer.service;

import com.portfolio.transactions.consumer.repository.ProcessedEventRepository;
import com.portfolio.transactions.outbox.model.TransactionAcceptedEvent;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;

@Service
public class TransactionEventProcessingService {

    private static final Logger log =
            LoggerFactory.getLogger(
                    TransactionEventProcessingService.class
            );

    private final ProcessedEventRepository repository;

    public TransactionEventProcessingService(
            ProcessedEventRepository repository) {
        this.repository = repository;
    }

    @Transactional
    public void process(TransactionAcceptedEvent event) {

        int inserted = repository.insertIfNotProcessed(
                event.eventId(),
                "TRANSACTION_ACCEPTED",
                event.transactionId(),
                OffsetDateTime.now()
        );

        if (inserted == 0) {
            log.info(
                    "Duplicate event ignored: {}",
                    event.eventId()
            );
            return;
        }

        // Business processing will be implemented here.
        log.info(
                "Processing transaction event. Event ID: {}, Transaction ID: {}",
                event.eventId(),
                event.transactionId()
        );
    }
}
