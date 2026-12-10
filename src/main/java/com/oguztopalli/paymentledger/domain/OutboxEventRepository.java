package com.oguztopalli.paymentledger.domain;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    /**
     * Locks and returns a batch of pending outbox events while skipping rows already locked
     * by concurrent relay instances (safe horizontal scaling).
     */
    @Query(value = """
            SELECT *
              FROM outbox_events
             WHERE status = 'PENDING'
             ORDER BY created_at ASC
             LIMIT :batchSize
               FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> claimPendingBatch(@Param("batchSize") int batchSize);

    List<OutboxEvent> findByAggregateId(UUID aggregateId);
}
