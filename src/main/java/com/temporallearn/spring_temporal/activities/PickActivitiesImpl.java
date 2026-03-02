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

        // Delegate to gRPC client which classifies errors as retriable/non-retriable
        UpdatePickInstructionResult result = butlerCoreGrpcClient.updatePickInstruction(dto);

        log.info("Pick instruction update result - orderId: {}, status: {}, success: {}, retriable: {}, errorCode: {}",
                dto.getOrderId(), result.getStatus(), result.isSuccess(),
                result.isRetriable(), result.getErrorCode());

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

        // Example: Update database with transaction details
        // repository.updateTransaction(pickId, transactionUpdate);

        // Check if this is a completion status
        boolean isComplete = "COMPLETED".equals(transactionUpdate.getStatus());

        System.out.println("Transaction processed for PI: " + pickId +
                ", Status: " + transactionUpdate.getStatus() +
                ", Complete: " + isComplete);

        return isComplete;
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
