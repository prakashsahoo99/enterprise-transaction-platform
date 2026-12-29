
package com.portfolio.transactions.outbox.service;

import com.portfolio.transactions.config.KafkaTopicConfig;
import com.portfolio.transactions.outbox.entity.OutboxEvent;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
@ConditionalOnProperty(
        name = "outbox.publisher.enabled",
        havingValue = "true",
        matchIfMissing = true
)
public class OutboxPublisher {

    private static final Logger log =
            LoggerFactory.getLogger(OutboxPublisher.class);

    private static final int MAX_ATTEMPTS = 5;
    private static final long BASE_RETRY_SECONDS = 5;
    private static final long MAX_RETRY_SECONDS = 300;
    private static final long SEND_TIMEOUT_SECONDS = 10;

    private final OutboxEventClaimService claimService;
    private final OutboxEventCompletionService completionService;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Value("${outbox.publisher.worker-id:local-outbox-publisher}")
    private String workerId;

    @Value("${outbox.publisher.batch-size:50}")
    private int batchSize;

    @Value("${outbox.lease-duration-seconds:120}")
    private int leaseDurationSeconds;

    public OutboxPublisher(
            OutboxEventClaimService claimService,
            OutboxEventCompletionService completionService,
            KafkaTemplate<String, String> kafkaTemplate) {

        this.claimService = claimService;
        this.completionService = completionService;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Scheduled(
            fixedDelayString =
                    "${outbox.publisher.fixed-delay-ms:5000}"
    )
    public void publishPendingEvents() {

        List<OutboxEvent> events = claimService.claimEvents(
                workerId,
                batchSize,
                leaseDurationSeconds
        );

        for (OutboxEvent event : events) {
            publishEvent(event);
        }
    }

    private void publishEvent(OutboxEvent event) {

        try {
            kafkaTemplate.send(
                    KafkaTopicConfig.TRANSACTION_EVENTS,
                    event.getAggregateId().toString(),
                    event.getPayload().toString()
            ).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            completionService.markPublished(
                    event.getId(), workerId
            );

            log.info("Published outbox event: {}", event.getId());

        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();

            handleFailure(event, exception);

        } catch (Exception exception) {
            handleFailure(event, exception);
        }
    }

    private void handleFailure(
            OutboxEvent event,
            Exception exception) {

        long delay = Math.min(
                BASE_RETRY_SECONDS *
                        (1L << Math.min(event.getRetryCount(), 10)),
                MAX_RETRY_SECONDS
        );

        String error = exception.getMessage() == null
                ? exception.getClass().getSimpleName()
                : exception.getMessage();

        try {
            completionService.scheduleRetry(
                    event.getId(),
                    workerId,
                    error,
                    MAX_ATTEMPTS,
                    delay
            );

            log.warn(
                    "Failed to publish event {}. Retry scheduled in {} seconds",
                    event.getId(),
                    delay,
                    exception
            );

        } catch (Exception completionException) {
            log.error(
                    "Could not update failed event {}. Lease recovery will handle it",
                    event.getId(),
                    completionException
            );
        }
    }
}
