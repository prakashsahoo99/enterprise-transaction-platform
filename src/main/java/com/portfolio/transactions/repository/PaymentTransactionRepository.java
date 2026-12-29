package com.portfolio.transactions.repository;

import com.portfolio.transactions.domain.PaymentTransaction;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

public interface PaymentTransactionRepository
        extends JpaRepository<PaymentTransaction, UUID> {

    Optional<PaymentTransaction> findByIdempotencyKey(String idempotencyKey);

    /*
     * PostgreSQL atomically inserts the record only if the idempotency key
     * has not already been used. Under concurrent requests, one insert wins.
     * The other request waits for the competing transaction and then inserts
     * zero rows, after which the service reads the existing transaction.
     */
    @Modifying
    @Query(value = """
        INSERT INTO payment_transaction
            (id, idempotency_key, reference, amount, currency, status, created_at)
        VALUES
            (:id, :idempotencyKey, :reference, :amount, :currency, :status, :createdAt)
        ON CONFLICT (idempotency_key) DO NOTHING
        """, nativeQuery = true)
    int insertIfIdempotencyKeyIsNew(
            @Param("id") UUID id,
            @Param("idempotencyKey") String idempotencyKey,
            @Param("reference") String reference,
            @Param("amount") BigDecimal amount,
            @Param("currency") String currency,
            @Param("status") String status,
            @Param("createdAt") Instant createdAt);
}
