package com.oguztopalli.paymentledger.domain;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.UUID;

public interface IdempotencyRecordRepository extends JpaRepository<IdempotencyRecord, String> {

    /**
     * Atomically claims an Idempotency-Key inside the active PostgreSQL transaction.
     * Concurrent transactions attempting the same key block on the primary key index until
     * the claiming transaction commits (returning 0) or rolls back (allowing retry).
     */
    @Modifying
    @Query(value = """
            INSERT INTO idempotency_records
                (idempotency_key, request_hash, status, created_at, updated_at, expires_at)
            VALUES (:key, :requestHash, 'IN_PROGRESS', :now, :now, :expiresAt)
            ON CONFLICT (idempotency_key) DO NOTHING
            """, nativeQuery = true)
    int tryClaimKey(
            @Param("key") String key,
            @Param("requestHash") String requestHash,
            @Param("now") Instant now,
            @Param("expiresAt") Instant expiresAt
    );

    @Modifying
    @Query(value = """
            UPDATE idempotency_records
               SET status = 'COMPLETED',
                   response_status = :responseStatus,
                   response_body = :responseBody,
                   transfer_id = :transferId,
                   updated_at = :updatedAt
             WHERE idempotency_key = :key
            """, nativeQuery = true)
    int markCompleted(
            @Param("key") String key,
            @Param("responseStatus") int responseStatus,
            @Param("responseBody") String responseBody,
            @Param("transferId") UUID transferId,
            @Param("updatedAt") Instant updatedAt
    );
}
