
package com.portfolio.transactions.consumer.repository;

import com.portfolio.transactions.consumer.entity.DltEvent;
import com.portfolio.transactions.consumer.entity.DltEventStatus;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Repository for managing failed Kafka events.
 * <p>
 * Provides database operations for DLT event persistence,
 * investigation and recovery workflows.
 */
@Repository
public interface DltEventRepository
        extends JpaRepository<DltEvent, UUID> {

    /**
     * Finds a DLT record using its original business event ID.
     */
    Optional<DltEvent> findByEventId(UUID eventId);

    /**
     * Retrieves DLT records by their recovery status.
     */
    Page<DltEvent> findByStatus(
            DltEventStatus status,
            Pageable pageable
    );

    /**
     * Retrieves all pending events in creation order.
     */
    List<DltEvent> findByStatusOrderByCreatedAtAsc(
            DltEventStatus status
    );

    /**
     * Checks whether a Kafka record has already been persisted.
     * <p>
     * Topic, partition and offset uniquely identify a Kafka record.
     */
    boolean existsByOriginalTopicAndOriginalPartitionAndOriginalOffset(
            String originalTopic,
            Integer originalPartition,
            Long originalOffset
    );

    /**
     * Atomically inserts a failed Kafka record.
     * <p>
     * Kafka may deliver the same DLT record more than once.
     * The unique constraint on topic, partition and offset ensures
     * that only one database record is created.
     *
     * @return 1 if inserted, 0 if the record already exists
     */
    @Modifying
    @Query(value = """
            INSERT INTO dlt_event (
                id,
                event_id,
                event_type,
                aggregate_id,
                payload,
                original_topic,
                original_partition,
                original_offset,
                failure_reason,
                status,
                replay_count,
                created_at
            )
            VALUES (
                :id,
                :eventId,
                :eventType,
                :aggregateId,
                :payload,
                :originalTopic,
                :originalPartition,
                :originalOffset,
                :failureReason,
                'PENDING',
                0,
                :createdAt
            )
            ON CONFLICT (
                original_topic,
                original_partition,
                original_offset
            ) DO NOTHING
            """, nativeQuery = true)
    int insertIfNotExists(
            @Param("id") UUID id,
            @Param("eventId") UUID eventId,
            @Param("eventType") String eventType,
            @Param("aggregateId") UUID aggregateId,
            @Param("payload") String payload,
            @Param("originalTopic") String originalTopic,
            @Param("originalPartition") Integer originalPartition,
            @Param("originalOffset") Long originalOffset,
            @Param("failureReason") String failureReason,
            @Param("createdAt") OffsetDateTime createdAt
    );
}
