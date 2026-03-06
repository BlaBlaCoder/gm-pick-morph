package com.temporallearn.spring_temporal.entity;

import jakarta.persistence.*;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Persists each transaction update event received from downstream.
 *
 * Sync semantics:
 *  - correlationId groups logically related updates (can repeat across multiple events).
 *  - uuid uniquely identifies each individual event payload (always distinct).
 *
 * When a new event arrives:
 *  1. If uuid already exists → duplicate, discard.
 *  2. If correlationId exists but uuid is different → new update for same transaction, apply sync.
 *  3. Neither exists → first event for this correlation, insert fresh.
 */
@Data
@NoArgsConstructor
@Entity
@Table(
    name = "transaction_updates",
    indexes = {
        @Index(name = "idx_tx_correlation_id",       columnList = "correlation_id"),
        @Index(name = "idx_tx_order_id",             columnList = "order_id"),
        @Index(name = "idx_tx_order_correlation",    columnList = "order_id,correlation_id"),
        @Index(name = "idx_tx_pick_instruction",     columnList = "pick_instruction_id")
    }
)
public class TransactionUpdateEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** Unique per event — used to detect duplicates. */
    @Column(name = "uuid", unique = true, nullable = false)
    private String uuid;

    /**
     * Groups related updates for the same logical transaction.
     * May repeat across multiple events; combined with uuid for sync decisions.
     */
    @Column(name = "correlation_id", nullable = false)
    private String correlationId;

    @Column(name = "order_id", nullable = false)
    private String orderId;

    @Column(name = "pick_instruction_id", nullable = false)
    private String pickInstructionId;

    /** e.g. "UPDATE", "CANCEL", "COMPLETE", "RETRY" */
    @Column(name = "command", length = 50)
    private String command;

    /** e.g. "PICK", "DROP", "SCAN" */
    @Column(name = "transaction_type", length = 50)
    private String transactionType;

    @Column(name = "processed_qty")
    private int processedQty;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", length = 50)
    private TransactionStatusEnum status;

    @Column(name = "additional_info", columnDefinition = "TEXT")
    private String additionalInfo;

    @Column(name = "received_at", nullable = false, updatable = false)
    private Instant receivedAt = Instant.now();
}
