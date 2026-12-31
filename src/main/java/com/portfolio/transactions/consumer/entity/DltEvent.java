
package com.portfolio.transactions.consumer.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * Represents a failed Kafka event stored for operational recovery.
 *
 * This entity maps to the dlt_event PostgreSQL table.
 * It retains the original payload and Kafka source information
 * so that operators can investigate and replay failed messages.
 */
@Entity
@Table(name = "dlt_event")
public class DltEvent {

    @Id
    private UUID id;

    // Original business event ID. Null for malformed messages.
    @Column(name = "event_id")
    private UUID eventId;

    @Column(name = "event_type", length = 100)
    private String eventType;

    // Transaction ID associated with the original event.
    @Column(name = "aggregate_id")
    private UUID aggregateId;

    // Original message, stored as TEXT to support malformed JSON.
    @Column(name = "payload", nullable = false, columnDefinition = "text")
    private String payload;

    @Column(name = "original_topic", nullable = false)
    private String originalTopic;

    @Column(name = "original_partition", nullable = false)
    private Integer originalPartition;

    @Column(name = "original_offset", nullable = false)
    private Long originalOffset;

    @Column(name = "failure_reason", columnDefinition = "text")
    private String failureReason;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    private DltEventStatus status;

    @Column(name = "replay_count", nullable = false)
    private Integer replayCount;

    @Column(name = "created_at", nullable = false)
    private OffsetDateTime createdAt;

    @Column(name = "last_replayed_at")
    private OffsetDateTime lastReplayedAt;

    /**
     * Required by JPA.
     */
    protected DltEvent() {
    }

    public DltEvent(
            UUID id,
            UUID eventId,
            String eventType,
            UUID aggregateId,
            String payload,
            String originalTopic,
            Integer originalPartition,
            Long originalOffset,
            String failureReason,
            DltEventStatus status,
            Integer replayCount,
            OffsetDateTime createdAt) {

        this.id = id;
        this.eventId = eventId;
        this.eventType = eventType;
        this.aggregateId = aggregateId;
        this.payload = payload;
        this.originalTopic = originalTopic;
        this.originalPartition = originalPartition;
        this.originalOffset = originalOffset;
        this.failureReason = failureReason;
        this.status = status;
        this.replayCount = replayCount;
        this.createdAt = createdAt;
    }

    public UUID getId() {
        return id;
    }

    public UUID getEventId() {
        return eventId;
    }

    public String getEventType() {
        return eventType;
    }

    public UUID getAggregateId() {
        return aggregateId;
    }

    public String getPayload() {
        return payload;
    }

    public String getOriginalTopic() {
        return originalTopic;
    }

    public Integer getOriginalPartition() {
        return originalPartition;
    }

    public Long getOriginalOffset() {
        return originalOffset;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public DltEventStatus getStatus() {
        return status;
    }

    public Integer getReplayCount() {
        return replayCount;
    }

    public OffsetDateTime getCreatedAt() {
        return createdAt;
    }

    public OffsetDateTime getLastReplayedAt() {
        return lastReplayedAt;
    }
}
