package com.temporallearn.spring_temporal.repository;

import com.temporallearn.spring_temporal.entity.TransactionStatusEnum;
import com.temporallearn.spring_temporal.entity.TransactionUpdateEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface TransactionUpdateRepository extends JpaRepository<TransactionUpdateEntity, Long> {

    /** True if this exact event was already persisted — use for deduplication. */
    boolean existsByUuid(String uuid);

    /**
     * All events for the same correlationId, ordered by arrival time.
     * Multiple transactions per order will each have their own correlationId.
     */
    List<TransactionUpdateEntity> findByCorrelationIdOrderByReceivedAtAsc(String correlationId);

    /**
     * All transactions received for a given order, across all correlationIds, in order.
     * Use this to view the full lifecycle of an order.
     */
    List<TransactionUpdateEntity> findByOrderIdOrderByReceivedAtAsc(String orderId);

    /** All updates for a given pick instruction across all correlationIds. */
    List<TransactionUpdateEntity> findByPickInstructionIdOrderByReceivedAtAsc(String pickInstructionId);

    /** Check if any update with a given status exists for an order. */
    boolean existsByOrderIdAndStatus(String orderId, TransactionStatusEnum status);
}
