
package com.portfolio.transactions.outbox.repository;

import com.portfolio.transactions.outbox.entity.OutboxEvent;
import jakarta.persistence.LockModeType;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

public interface OutboxEventRepository
        extends JpaRepository<OutboxEvent, UUID> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query(value = """
            SELECT *
            FROM outbox_event
            WHERE status = 'PENDING'
              AND (next_attempt_at IS NULL OR next_attempt_at <= :now)
            ORDER BY created_at
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> findEventsToClaim(
            @Param("now") OffsetDateTime now,
            @Param("batchSize") int batchSize
    );

    @Modifying
    @Query(value = """
        UPDATE outbox_event
        SET status = 'PENDING',
            locked_by = NULL,
            locked_until = NULL
        WHERE status = 'PROCESSING'
          AND locked_until <= :now
        """, nativeQuery = true)
    int recoverExpiredEvents(@Param("now") OffsetDateTime now);
}
