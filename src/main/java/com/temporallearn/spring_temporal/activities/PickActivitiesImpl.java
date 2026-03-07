package com.temporallearn.spring_temporal.activities;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.temporallearn.spring_temporal.dto.Order;
import com.temporallearn.spring_temporal.dto.OrderLine;
import com.temporallearn.spring_temporal.dto.PickInstruction;
import com.temporallearn.spring_temporal.dto.TransactionUpdate;
import com.temporallearn.spring_temporal.dto.UpdatePickInstructionDto;
import com.temporallearn.spring_temporal.dto.UpdatePickInstructionResult;
import com.temporallearn.spring_temporal.grpc.ButlerCoreGrpcClient;
import com.greyorange.butler.core.grpc.GetPickInstructionStatusResponse;

import lombok.extern.slf4j.Slf4j;


@Component
@Slf4j
public class PickActivitiesImpl implements PickActivities {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    private ButlerCoreGrpcClient butlerCoreGrpcClient;

        // Transaction status persistence (replaces in-memory map)
        @org.springframework.beans.factory.annotation.Autowired
        private com.temporallearn.spring_temporal.repository.TransactionStatusRepository transactionStatusRepository;

        // Retry configuration for updatePickInstruction calls
        private final int UPDATE_MAX_RETRIES = 3;
        private final long RETRY_BASE_DELAY_MS = 1000L;

    // Assuming you have a Repository for DB operations
    // @Autowired private PickInstructionRepository repository;

    @Override
    public void publishOrderToKafka(PickInstruction pi) {
        // Transformation Logic: PickInstruction -> Order
        Order order = new Order();
        order.setOrderId(pi.getPickId()); // Use PI ID as Order ID
        OrderLine line = new OrderLine();
        line.setPickInstructionId(pi.getPickId());
        line.setItem(pi.getItem());
        line.setQty(pi.getQty());
        line.setUom(pi.getUom());
        line.setScannableBarcodes(pi.getScannableBarcodes());
        line.setPickLocation(pi.getPickLocation());
        line.setDropLocation(pi.getDropLocation());

        order.setOrderLines(java.util.List.of(line));

        // Publish to Kafka
        kafkaTemplate.send("orders-topic", order.getOrderId(), order);
        System.out.println("Published Order to Kafka: " + order.getOrderId());
    }

    @Override
    public UpdatePickInstructionResult updatePickInstruction(UpdatePickInstructionDto dto) {
        log.info("Updating pick instruction via Butler Core gRPC - orderId: {}, transactionId: {}",
                dto.getOrderId(), dto.getTransactionId());

        // Retry loop for retriable failures. Also special-case duplicate/already-exists
        // responses and treat them as success (idempotent write).
        String txId = dto.getTransactionId();
        int attempt = 0;
        UpdatePickInstructionResult result = UpdatePickInstructionResult.permanentError("UNKNOWN","No result");
        while (true) {
            attempt++;
            result = butlerCoreGrpcClient.updatePickInstruction(dto);

            log.info("Pick instruction update result - orderId: {}, status: {}, success: {}, retriable: {}, errorCode: {}",
                    dto.getOrderId(), result.getStatus(), result.isSuccess(),
                    result.isRetriable(), result.getErrorCode());

            // If success, record and return
            if (result.isSuccess()) {
                if (txId != null && !txId.isEmpty()) {
                    try {
                        com.temporallearn.spring_temporal.model.TransactionStatus ts = new com.temporallearn.spring_temporal.model.TransactionStatus(
                                txId, dto.getOrderId(), "SUCCESS", java.time.Instant.now());
                        transactionStatusRepository.save(ts);
                    } catch (Exception e) {
                        log.warn("Failed to persist transaction status SUCCESS for txId: {}", txId, e);
                    }
                }
                return result;
            }

            // Non-success — check for duplicate/already-exists semantics and treat as success
            String errorCode = result.getErrorCode();
            String message = result.getMessage() != null ? result.getMessage().toLowerCase() : "";
            if ("ALREADY_EXISTS".equalsIgnoreCase(errorCode) || message.contains("duplicate") || message.contains("already exists")) {
                log.warn("Butler Core indicates duplicate transaction (treated as success) - txId: {}", txId);
                if (txId != null && !txId.isEmpty()) {
                    try {
                        com.temporallearn.spring_temporal.model.TransactionStatus ts = new com.temporallearn.spring_temporal.model.TransactionStatus(
                                txId, dto.getOrderId(), "SUCCESS", java.time.Instant.now());
                        transactionStatusRepository.save(ts);
                    } catch (Exception e) {
                        log.warn("Failed to persist transaction status for duplicate txId: {}", txId, e);
                    }
                }
                return UpdatePickInstructionResult.ok("SUCCESS", "Duplicate treated as success: " + result.getMessage());
            }

            // If retriable and attempts remain, sleep and retry
            if (result.isRetriable() && attempt <= UPDATE_MAX_RETRIES) {
                long backoff = RETRY_BASE_DELAY_MS * (1L << (attempt - 1));
                log.warn("Retriable error from Butler Core — attempt {}/{}; backing off {} ms; txId: {}. Error: {}",
                        attempt, UPDATE_MAX_RETRIES, backoff, txId, result.getMessage());
                try {
                    Thread.sleep(backoff);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    log.warn("Interrupted while backing off before retry", ie);
                    break;
                }
                // continue loop to retry
                continue;
            }

            // Permanent failure or retries exhausted — record failure and return
            if (txId != null && !txId.isEmpty()) {
                try {
                    com.temporallearn.spring_temporal.model.TransactionStatus ts = new com.temporallearn.spring_temporal.model.TransactionStatus(
                            txId, dto.getOrderId(), "FAILED", java.time.Instant.now());
                    transactionStatusRepository.save(ts);
                } catch (Exception e) {
                    log.warn("Failed to persist transaction FAILED status for txId: {}", txId, e);
                }
            }
            // exit loop and return the last result
            break;
        }

        return result;
    }

    @Override
    public boolean isPickInstructionComplete(String pickId) {
        log.info("Checking pick instruction completion status - pickId: {}", pickId);

        try {
            GetPickInstructionStatusResponse statusResponse = butlerCoreGrpcClient.getPickInstructionStatus(pickId);

            log.info("Pick instruction status - pickId: {}, status: {}, isComplete: {}, totalQty: {}, processedQty: {}, remainingQty: {}",
                    pickId,
                    statusResponse.getStatus(),
                    statusResponse.getIsComplete(),
                    statusResponse.getTotalQty(),
                    statusResponse.getProcessedQty(),
                    statusResponse.getRemainingQty());

            return statusResponse.getIsComplete();

        } catch (Exception e) {
            log.error("Failed to check pick instruction status - pickId: {}", pickId, e);
            throw new RuntimeException("Failed to get pick instruction status: " + e.getMessage(), e);
        }
    }

    @Override
    public void markPickInstructionComplete(String pickId) {
        System.out.println("Finalizing Workflow: Pick Instruction " + pickId + " is COMPLETE.");
        //Check and mark pi complete from butler core
        // repository.updateStatus(pickId, "COMPLETED");
    }

    @Override
    public void markPickInstructionFailed(String pickId, String transactionId, String failureReason) {
        log.error("Pick Instruction FAILED - pickId: {}, transactionId: {}, reason: {}",
                pickId, transactionId, failureReason);

        System.out.println("Finalizing Workflow: Pick Instruction " + pickId + " FAILED. Reason: " + failureReason);

        // Update database with failed status
        // repository.updateStatus(pickId, "FAILED");
        // repository.setFailureReason(pickId, failureReason);

        // Optionally notify upstream system about the failure
        // notificationService.notifyPickInstructionFailed(pickId, transactionId, failureReason);
    }

    @Override
    public void sendTransactionKafkaEvent(TransactionUpdate transactionUpdate) {
        // Send transaction details to Kafka for downstream consumers
        log.info("Sending transaction event to Kafka for pickId: {}, transactionId: {}",
                transactionUpdate.getPickId(), transactionUpdate.getTransactionId());

        kafkaTemplate.send("transaction-events-topic",
                transactionUpdate.getPickId(),
                transactionUpdate);

        System.out.println("Published Transaction Event to Kafka: " + transactionUpdate.getTransactionId());
    }

    @Override
    public boolean processTransactionUpdate(String pickId, TransactionUpdate transactionUpdate) {
        // Process the transaction update - update DB, check completion status
        log.info("Processing transaction update for pickId: {}, transactionId: {}, type: {}",
                pickId, transactionUpdate.getTransactionId(), transactionUpdate.getTransactionType());

        String txId = transactionUpdate.getTransactionId();

        // Duplicate detection: check persistent store
        if (txId != null && !txId.isEmpty()) {
            try {
                java.util.Optional<com.temporallearn.spring_temporal.model.TransactionStatus> existing = transactionStatusRepository.findById(txId);
                if (existing.isPresent()) {
                    String status = existing.get().getStatus();
                    if ("SUCCESS".equals(status)) {
                        log.info("Duplicate transaction detected (persisted) - ignoring txId: {} for pickId: {}", txId, pickId);
                        boolean isCompleteDup = "COMPLETED".equalsIgnoreCase(transactionUpdate.getStatus());
                        return isCompleteDup;
                    }
                    if ("IN_PROGRESS".equals(status)) {
                        log.info("Transaction already in progress (persisted) - txId: {} for pickId: {}", txId, pickId);
                    }
                    // If FAILED, allow re-processing below (e.g., retry)
                }
            } catch (Exception e) {
                log.warn("Failed to read persisted transaction status for txId: {} — falling back to processing", txId, e);
            }
            // Mark as in-progress persistently
            try {
                com.temporallearn.spring_temporal.model.TransactionStatus ts = new com.temporallearn.spring_temporal.model.TransactionStatus(
                        txId, pickId, "IN_PROGRESS", java.time.Instant.now());
                transactionStatusRepository.save(ts);
            } catch (Exception e) {
                log.warn("Failed to persist IN_PROGRESS for txId: {} — continuing in-memory", txId, e);
            }
        }

        // Example: Update database with transaction details
        // repository.updateTransaction(pickId, transactionUpdate);

        // Simulate processing and persist status. Retry on transient exceptions.
        int attempts = 0;
        int maxAttempts = 3;
        while (true) {
            attempts++;
            try {
                // Perform processing work here. If it throws, we'll retry.
                boolean isComplete = "COMPLETED".equalsIgnoreCase(transactionUpdate.getStatus());

                // Mark success persistently
                if (txId != null && !txId.isEmpty()) {
                    try {
                        com.temporallearn.spring_temporal.model.TransactionStatus ts = new com.temporallearn.spring_temporal.model.TransactionStatus(
                                txId, pickId, "SUCCESS", java.time.Instant.now());
                        transactionStatusRepository.save(ts);
                    } catch (Exception e) {
                        log.warn("Failed to persist SUCCESS status for txId: {}", txId, e);
                    }
                }

                System.out.println("Transaction processed for PI: " + pickId +
                        ", Status: " + transactionUpdate.getStatus() +
                        ", Complete: " + isComplete);

                return isComplete;
            } catch (Exception e) {
                log.warn("Error processing transaction update for pickId: {}, txId: {}, attempt: {}", pickId, txId, attempts, e);
                if (attempts >= maxAttempts) {
                    log.error("Exceeded max attempts processing transaction update for pickId: {}, txId: {}", pickId, txId);
                    if (txId != null && !txId.isEmpty()) {
                        try {
                            com.temporallearn.spring_temporal.model.TransactionStatus ts = new com.temporallearn.spring_temporal.model.TransactionStatus(
                                    txId, pickId, "FAILED", java.time.Instant.now());
                            transactionStatusRepository.save(ts);
                        } catch (Exception ex) {
                            log.warn("Failed to persist FAILED status for txId: {}", txId, ex);
                        }
                    }
                    // Notify Butler Core of failure for visibility
                    try {
                        markFailureInButlerCore(pickId, "PROCESSING_FAILED", e.getMessage());
                    } catch (Exception ignore) {
                        log.warn("Failed to notify Butler Core of processing failure for pickId: {}", pickId, ignore);
                    }
                    // Treat as not complete
                    return false;
                }

                // Backoff before retry
                try {
                    Thread.sleep(500L * attempts);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    log.warn("Interrupted during processing backoff", ie);
                    if (txId != null && !txId.isEmpty()) {
                        try {
                            com.temporallearn.spring_temporal.model.TransactionStatus ts = new com.temporallearn.spring_temporal.model.TransactionStatus(
                                    txId, pickId, "FAILED", java.time.Instant.now());
                            transactionStatusRepository.save(ts);
                        } catch (Exception ex) {
                            log.warn("Failed to persist FAILED status for txId: {} after interruption", txId, ex);
                        }
                    }
                    return false;
                }
            }
        }
    }

    @Override
    public void markFailureInButlerCore(String pickId, String errorCode, String errorMessage) {
        log.error("Marking failure in Butler Core for pickId: {}, errorCode: {}, errorMessage: {}",
                pickId, errorCode, errorMessage);

        try {
            // Build a minimal update DTO to notify Butler Core of the failure.
            // The orderId maps to pickId; other fields carry the error context.
            UpdatePickInstructionDto failureDto = UpdatePickInstructionDto.builder()
                    .orderId(pickId)
                    .build();

            // Attempt to update Butler Core — even if it fails, we log and move on.
            // The onWorkflowComplete cleanup will detect any status mismatch.
            UpdatePickInstructionResult result = butlerCoreGrpcClient.updatePickInstruction(failureDto);
            log.info("Butler Core failure notification result for pickId: {} — status: {}, success: {}",
                    pickId, result.getStatus(), result.isSuccess());
        } catch (Exception e) {
            log.warn("Failed to notify Butler Core of failure for pickId: {}. " +
                    "Non-critical — onWorkflowComplete will detect mismatch.", pickId, e);
        }

        // Also update local DB status (placeholder)
        // repository.updateStatus(pickId, "FAILED");
        // repository.setFailureDetails(pickId, errorCode, errorMessage);
    }

    @Override
    public void onWorkflowComplete(String pickId, String internalStatus, String failureReason) {
        log.info("Workflow completing for pickId: {} — running cleanup and validation. internalStatus: {}",
                pickId, internalStatus);

        // 1. Query Butler Core for the external status of this pick instruction
        String externalStatus = null;
        boolean externalIsComplete = false;
        try {
            GetPickInstructionStatusResponse externalResponse = butlerCoreGrpcClient.getPickInstructionStatus(pickId);
            externalStatus = externalResponse.getStatus();
            externalIsComplete = externalResponse.getIsComplete();

            log.info("External status from Butler Core — pickId: {}, status: {}, isComplete: {}, " +
                            "totalQty: {}, processedQty: {}, remainingQty: {}",
                    pickId, externalStatus, externalIsComplete,
                    externalResponse.getTotalQty(),
                    externalResponse.getProcessedQty(),
                    externalResponse.getRemainingQty());
        } catch (Exception e) {
            log.warn("Failed to fetch external status from Butler Core for pickId: {}. " +
                    "Proceeding with cleanup using internal status only.", pickId, e);
        }

        // 2. Validate consistency between internal and external status
        if (externalStatus != null) {
            boolean statusMismatch = false;

            if ("COMPLETED".equals(internalStatus) && !externalIsComplete) {
                log.warn("STATUS MISMATCH — pickId: {} is COMPLETED internally but NOT complete in Butler Core (status: {})",
                        pickId, externalStatus);
                statusMismatch = true;
            } else if ("FAILED".equals(internalStatus) && externalIsComplete) {
                log.warn("STATUS MISMATCH — pickId: {} is FAILED internally but COMPLETE in Butler Core (status: {})",
                        pickId, externalStatus);
                statusMismatch = true;
            } else if ("CANCELLED".equals(internalStatus) && externalIsComplete) {
                log.warn("STATUS MISMATCH — pickId: {} is CANCELLED internally but COMPLETE in Butler Core (status: {})",
                        pickId, externalStatus);
                statusMismatch = true;
            }

            if (!statusMismatch) {
                log.info("Status validation PASSED — pickId: {} internal [{}] consistent with external [{}]",
                        pickId, internalStatus, externalStatus);
            }
        }

        // 3. Publish workflow-complete audit event to Kafka
        try {
            java.util.Map<String, Object> auditEvent = new java.util.LinkedHashMap<>();
            auditEvent.put("pickId", pickId);
            auditEvent.put("internalStatus", internalStatus);
            auditEvent.put("externalStatus", externalStatus);
            auditEvent.put("externalIsComplete", externalIsComplete);
            auditEvent.put("failureReason", failureReason);
            auditEvent.put("timestamp", java.time.Instant.now().toString());

            kafkaTemplate.send("workflow-complete-events-topic", pickId, auditEvent);
            log.info("Published workflow-complete audit event to Kafka for pickId: {}", pickId);
        } catch (Exception e) {
            log.warn("Failed to publish workflow-complete audit event for pickId: {}. Non-critical.", pickId, e);
        }

        // 4. Final DB cleanup (placeholder)
        // repository.finalizeWorkflow(pickId, internalStatus, failureReason);

        log.info("Workflow cleanup complete for pickId: {} — final status: {}", pickId, internalStatus);
    }
}
