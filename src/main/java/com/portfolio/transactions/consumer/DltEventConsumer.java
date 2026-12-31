
package com.portfolio.transactions.consumer;

import com.portfolio.transactions.consumer.service.DltEventPersistenceService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumes failed messages from the Dead Letter Topic (DLT).
 *
 * The original failed message and its Kafka metadata are delegated
 * to DltEventPersistenceService for database persistence.
 */
@Component
public class DltEventConsumer {

    private static final Logger log =
            LoggerFactory.getLogger(DltEventConsumer.class);

    private final DltEventPersistenceService persistenceService;

    public DltEventConsumer(
            DltEventPersistenceService persistenceService) {
        this.persistenceService = persistenceService;
    }

    /**
     * Listens to the transaction DLT using a dedicated consumer group.
     *
     * A separate group ensures that DLT consumption does not interfere
     * with the primary transaction event consumer.
     */
    @KafkaListener(
            topics = "${app.kafka.topics.transaction-events-dlt}",
            groupId = "${spring.kafka.consumer.group-id}-dlt"
    )
    public void consume(ConsumerRecord<String, String> record) {

        log.info(
                "Received failed event from DLT. Topic: {}, Partition: {}, Offset: {}",
                record.topic(),
                record.partition(),
                record.offset()
        );

        // Persist the original failed event and its failure metadata.
        // Exceptions are deliberately propagated so Kafka can apply
        // its configured error-handling policy.
        persistenceService.persist(record);

        log.info(
                "DLT event persisted. Original topic: {}, partition: {}, offset: {}",
                record.headers().lastHeader(
                        "kafka_dlt-original-topic") != null
                        ? new String(record.headers()
                        .lastHeader("kafka_dlt-original-topic").value())
                        : "unknown",
                record.partition(),
                record.offset()
        );
    }
}
