
package com.portfolio.transactions.outbox.entity;

import com.fasterxml.jackson.databind.JsonNode;
import com.portfolio.transactions.outbox.enums.OutboxEventStatus;
import jakarta.persistence.*;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.OffsetDateTime;
import java.util.UUID;

@Entity
@Table(name = "outbox_event")
public class OutboxEvent {

    @Id
    private UUID id;

    @Column(name = "aggregate_type", nullable = false, length = 50)
    private String aggregateType;

    @Column(name = "aggregate_id", nullable = false)
    private UUID aggregateId;

    @Column(name = "event_type", nullable = false, length = 100)
    private String eventType;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "payload", nullable = false, columnDefinition = "jsonb")
    private JsonNode payload;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private OutboxEventStatus status;

    @Column(name = "retry_count", nullable = false)
    private int retryCount;

    @Column(name = "created_at", nullable = false)
    private OffsetDateTime createdAt;

    @Column(name = "published_at")
    private OffsetDateTime publishedAt;

    @Column(name = "next_attempt_at")
    private OffsetDateTime nextAttemptAt;

    @Column(name = "last_error")
    private String lastError;

    @Column(name = "locked_by", length = 100)
    private String lockedBy;

    @Column(name = "locked_until")
    private OffsetDateTime lockedUntil;

    protected OutboxEvent() {
    }

    public OutboxEvent(
            UUID id,
            String aggregateType,
            UUID aggregateId,
            String eventType,
            JsonNode payload) {

        this.id = id;
        this.aggregateType = aggregateType;
        this.aggregateId = aggregateId;
        this.eventType = eventType;
        this.payload = payload;
        this.status = OutboxEventStatus.PENDING;
        this.retryCount = 0;
        this.createdAt = OffsetDateTime.now();
    }

    public UUID getId() {
        return id;
    }

    public String getAggregateType() {
        return aggregateType;
    }

    public UUID getAggregateId() {
        return aggregateId;
    }

    public String getEventType() {
        return eventType;
    }

    public JsonNode getPayload() {
        return payload;
    }

    public OutboxEventStatus getStatus() {
        return status;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public OffsetDateTime getCreatedAt() {
        return createdAt;
    }

    public OffsetDateTime getPublishedAt() {
        return publishedAt;
    }

    public OffsetDateTime getNextAttemptAt() {
        return nextAttemptAt;
    }

    public String getLastError() {
        return lastError;
    }

    public String getLockedBy() {
        return lockedBy;
    }

    public OffsetDateTime getLockedUntil() {
        return lockedUntil;
    }

    public void claim(String workerId, OffsetDateTime leaseExpiry) {
        this.status = OutboxEventStatus.PROCESSING;
        this.lockedBy = workerId;
        this.lockedUntil = leaseExpiry;
    }

    public void markPublished() {
        this.status = OutboxEventStatus.PUBLISHED;
        this.publishedAt = OffsetDateTime.now();
        this.lastError = null;
        this.nextAttemptAt = null;
        this.lockedBy = null;
        this.lockedUntil = null;
    }

    public void markFailed(String error) {
        this.retryCount++;
        this.lastError = error;
        this.status = OutboxEventStatus.FAILED;
        this.lockedBy = null;
        this.lockedUntil = null;
    }

    public void scheduleRetry(String error, int maxAttempts, long delaySeconds) {
        this.retryCount++;
        this.lastError = error;
        this.lockedBy = null;
        this.lockedUntil = null;

        if (this.retryCount >= maxAttempts) {
            this.status = OutboxEventStatus.FAILED;
            this.nextAttemptAt = null;
        } else {
            this.status = OutboxEventStatus.PENDING;
            this.nextAttemptAt = OffsetDateTime.now()
                    .plusSeconds(delaySeconds);
        }
    }

}
