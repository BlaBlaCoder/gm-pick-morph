package com.temporallearn.spring_temporal.activities;

import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.temporallearn.spring_temporal.dto.OrderDTO;
import com.temporallearn.spring_temporal.dto.PickInstruction;
import com.temporallearn.spring_temporal.dto.TransactionUpdate;
import com.temporallearn.spring_temporal.dto.UpdatePickInstructionDto;
import com.temporallearn.spring_temporal.dto.UpdatePickInstructionResult;
import com.temporallearn.spring_temporal.entity.OrderEntity;
import com.temporallearn.spring_temporal.entity.OrderLineEntity;
import com.temporallearn.spring_temporal.entity.OrderStatusEnum;
import com.temporallearn.spring_temporal.entity.OrderSubStatusEnum;
import com.temporallearn.spring_temporal.entity.PickInstructionEntity;
import com.temporallearn.spring_temporal.entity.TransactionStatusEnum;
import com.temporallearn.spring_temporal.grpc.ButlerCoreGrpcClient;
import com.temporallearn.spring_temporal.repository.OrderLineRepository;
import com.temporallearn.spring_temporal.repository.OrderRepository;
import com.temporallearn.spring_temporal.repository.PickInstructionRepository;
import com.greyorange.butler.core.grpc.GetPickInstructionStatusResponse;

import lombok.extern.slf4j.Slf4j;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;


@Component
@Slf4j
public class PickActivitiesImpl implements PickActivities {


    @Autowired
    private KafkaOrderCreationStep kafkaOrderCreationStep;

    private List<IFlowStep> steps;

    @PostConstruct
    private void initSteps() {
        steps = List.of(
            kafkaOrderCreationStep,
            new ValidOrderCreationStep(),
            new TransacationProcessingStep()
        );
    }
    
    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    private ButlerCoreGrpcClient butlerCoreGrpcClient;

    @Autowired
    private OrderRepository orderRepository;


    @Override
    public IContext execute(IContext context) {
            log.info("Starting PickActivities workflow execution with context: {}", context);
            for (IFlowStep step : steps) {
                try {
                     step.Validate(context);
                     step.process(context);
                     step.postprocess(context);

                } catch (Exception e) {
                    log.error("Error executing step {}: {}", step.getClass().getSimpleName(), e.getMessage(), e);
                    throw new RuntimeException("Workflow execution failed at step " + step.getClass().getSimpleName() + ": " + e.getMessage(), e);
                }
            }
            log.info("Completed PickActivities workflow execution with final context: {}", context);
        return null;
    }

    @Override
    public void publishOrderToKafka(PickInstruction pi) {
        // Persist to PostgreSQL (skip if already saved — handles RETRY calls)
        
        // log.info("Published OrderDTO to Kafka topic '{}' for orderId: {}", ordersTopic, orderDTO.getOrderId());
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
        log.info("Marking order COMPLETED for pickId: {}", pickId);
        orderRepository.findByOrderId(pickId).ifPresentOrElse(order -> {
            order.setStatus(OrderStatusEnum.COMPLETE);
            order.setSubStatus(OrderSubStatusEnum.DONE);
            order.setUpdatedAt(Instant.now());
            orderRepository.save(order);
            log.info("Order status updated to COMPLETED/DONE for pickId: {}", pickId);
        }, () -> log.warn("Order not found for pickId: {} — cannot mark complete", pickId));
    }

    @Override
    public void markPickInstructionFailed(String pickId, String transactionId, String failureReason) {
        log.error("Pick Instruction FAILED - pickId: {}, transactionId: {}, reason: {}",
                pickId, transactionId, failureReason);

        // Derive substatus: "Cancelled" prefix → CANCELLED, otherwise → EXCEPTION
        OrderSubStatusEnum subStatus = (failureReason != null && failureReason.startsWith("Cancelled"))
                ? OrderSubStatusEnum.CANCELLED
                : OrderSubStatusEnum.EXCEPTION;

        orderRepository.findByOrderId(pickId).ifPresentOrElse(order -> {
            order.setStatus(OrderStatusEnum.FAILED);
            order.setSubStatus(subStatus);
            order.setFailureReason(failureReason);
            order.setUpdatedAt(Instant.now());
            orderRepository.save(order);
            log.info("Order status updated to FAILED/{} for pickId: {}", subStatus, pickId);
        }, () -> log.warn("Order not found for pickId: {} — cannot mark failed", pickId));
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
        log.info("Processing transaction update for pickId: {}, transactionId: {}, status: {}, command: {}",
                pickId, transactionUpdate.getTransactionId(),
                transactionUpdate.getStatus(), transactionUpdate.getCommand());

        String txStatus  = transactionUpdate.getStatus();
        String txCommand = transactionUpdate.getCommand() != null
                ? transactionUpdate.getCommand().toUpperCase() : "UPDATE";

        OrderStatusEnum    incomingStatus    = resolveOrderStatus(txStatus, txCommand);
        OrderSubStatusEnum incomingSubStatus = resolveOrderSubStatus(txStatus, txCommand);

        orderRepository.findByOrderId(pickId).ifPresentOrElse(order -> {
            OrderStatusEnum    currentStatus    = order.getStatus();
            OrderSubStatusEnum currentSubStatus = order.getSubStatus();

            OrderStatusEnum    mergedStatus    = mergeOrderStatus(currentStatus, incomingStatus);
            OrderSubStatusEnum mergedSubStatus = mergeOrderSubStatus(
                    currentStatus, currentSubStatus, incomingStatus, incomingSubStatus);

            order.setStatus(mergedStatus);
            order.setSubStatus(mergedSubStatus);
            if (OrderStatusEnum.FAILED.equals(mergedStatus)) {
                order.setFailureReason(transactionUpdate.getAdditionalInfo());
            } else {
                order.setFailureReason(null);
            }
            order.setUpdatedAt(Instant.now());
            orderRepository.save(order);
            log.info("Order status merged: {}/{} + {}/{} → {}/{} for pickId: {}",
                    currentStatus, currentSubStatus,
                    incomingStatus, incomingSubStatus,
                    mergedStatus, mergedSubStatus, pickId);
        }, () -> log.warn("Order not found for pickId: {} — cannot apply transaction update", pickId));

        TransactionStatusEnum ts = parseTransactionStatus(transactionUpdate.getStatus());
        return ts.isTerminal();
    }

    /**
     * Merges current and incoming order-level status.
     * If either side is PROCESSING (active transaction), the order stays PROCESSING.
     */
    private OrderStatusEnum mergeOrderStatus(OrderStatusEnum current, OrderStatusEnum incoming) {
        if (current == null) return incoming;
        if (OrderStatusEnum.PENDING.equals(current) || OrderStatusEnum.PENDING.equals(incoming)) {
            return OrderStatusEnum.PENDING;
        }
        if (OrderStatusEnum.FAILED.equals(current) && OrderStatusEnum.FAILED.equals(incoming)) {
            return OrderStatusEnum.FAILED;
        }
        return incoming;
    }

    /**
     * Merges current and incoming subStatus based on the combination of active transaction states.
     *
     * current PROCESSING/PICKING  + incoming FAILED(MISSING/DAMAGED) → PROCESSING/PARTIAL_PICKING
     * current FAILED(MISSING)     + incoming PROCESSING/PICKING       → PROCESSING/EXCEPTION
     * current PROCESSING          + incoming PROCESSING               → incoming substatus
     * current FAILED              + incoming FAILED                   → keep current substatus (first failure wins)
     */
    private OrderSubStatusEnum mergeOrderSubStatus(
            OrderStatusEnum currentStatus, OrderSubStatusEnum currentSubStatus,
            OrderStatusEnum incomingStatus, OrderSubStatusEnum incomingSubStatus) {

        if (currentStatus == null) return incomingSubStatus;

        boolean currentIsProcessing = OrderStatusEnum.PENDING.equals(currentStatus);
        boolean incomingIsProcessing = OrderStatusEnum.PENDING.equals(incomingStatus);
        boolean currentIsFailed     = OrderStatusEnum.FAILED.equals(currentStatus);
        boolean incomingIsFailed    = OrderStatusEnum.FAILED.equals(incomingStatus);

        // PICKING → MISSING/DAMAGED: partial pick — some items found, some missing
        if (currentIsProcessing && incomingIsFailed) {
            return OrderSubStatusEnum.PARTIAL_PICKING;
        }

        // MISSING/DAMAGED → PICKING: exception — failure was first, picking resumed for other items
        if (currentIsFailed && incomingIsProcessing) {
            return OrderSubStatusEnum.EXCEPTION;
        }

        // Both processing → take the incoming substatus (latest active state)
        if (currentIsProcessing && incomingIsProcessing) {
            return incomingSubStatus;
        }

        // Both failed → keep current (first failure description is preserved)
        if (currentIsFailed && incomingIsFailed) {
            return currentSubStatus;
        }

        return incomingSubStatus;
    }

    private OrderStatusEnum resolveOrderStatus(String txStatus, String txCommand) {
        if ("CANCEL".equals(txCommand))   return OrderStatusEnum.COMPLETE;
        if ("COMPLETE".equals(txCommand)) return OrderStatusEnum.COMPLETE;
        TransactionStatusEnum ts = parseTransactionStatus(txStatus);
        return switch (ts) {
            case CREATED                  -> OrderStatusEnum.CREATED;
            case PALLETIZING,
                 PALLETIZED,
                 PICKING,
                 PICKED                   -> OrderStatusEnum.PENDING;
            case COMPLETED                -> OrderStatusEnum.COMPLETE;
            case FAILED,
                 MISSING,
                 DAMAGED                  -> OrderStatusEnum.FAILED;
        };
    }

    private OrderSubStatusEnum resolveOrderSubStatus(String txStatus, String txCommand) {
        if ("CANCEL".equals(txCommand))   return OrderSubStatusEnum.CANCELLED;
        if ("COMPLETE".equals(txCommand)) return OrderSubStatusEnum.DONE;
        TransactionStatusEnum ts = parseTransactionStatus(txStatus);
        return switch (ts) {
            case CREATED     -> OrderSubStatusEnum.PENDING;
            case PALLETIZING -> OrderSubStatusEnum.PALLETIZING;
            case PALLETIZED  -> OrderSubStatusEnum.PALLETIZED;
            case PICKING     -> OrderSubStatusEnum.PICKING;
            case PICKED      -> OrderSubStatusEnum.PICKED;
            case COMPLETED   -> OrderSubStatusEnum.DONE;
            case FAILED      -> OrderSubStatusEnum.EXCEPTION;
            case MISSING     -> OrderSubStatusEnum.MISSING;
            case DAMAGED     -> OrderSubStatusEnum.DAMAGED;
        };
    }

    private TransactionStatusEnum parseTransactionStatus(String txStatus) {
        if (txStatus == null) return TransactionStatusEnum.PICKING;
        try {
            return TransactionStatusEnum.valueOf(txStatus.toUpperCase());
        } catch (IllegalArgumentException e) {
            log.warn("Unknown transaction status '{}', defaulting to PICKING", txStatus);
            return TransactionStatusEnum.PICKING;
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
