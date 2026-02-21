package com.temporallearn.spring_temporal.activities;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.temporallearn.spring_temporal.dto.Order;
import com.temporallearn.spring_temporal.dto.OrderLine;
import com.temporallearn.spring_temporal.dto.PickInstruction;
import com.temporallearn.spring_temporal.dto.TransactionUpdate;
import com.temporallearn.spring_temporal.grpc.ButlerCoreGrpcClient;
import com.temporallearn.spring_temporal.grpc.butlercore.UpdatePickInstructionResponse;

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
    public boolean updatePickInstruction(String pickId, String transactionId) {
        log.info("Updating pick instruction via Butler Core gRPC - pickId: {}, transactionId: {}", pickId, transactionId);
        
        try {
            // Call Butler Core gRPC service to update pick instruction
            UpdatePickInstructionResponse response = butlerCoreGrpcClient.updatePickInstruction(
                    pickId,
                    transactionId,
                    "IN_PROGRESS",  // Default status for item picked event
                    1,              // Default processed qty
                    null,           // Item - can be enhanced to pass from TransactionUpdate
                    null            // UOM - can be enhanced to pass from TransactionUpdate
            );

            if (!response.getSuccess()) {
                log.error("Butler Core failed to update pick instruction - pickId: {}, message: {}", 
                        pickId, response.getMessage());
                throw new RuntimeException("Butler Core update failed: " + response.getMessage());
            }

            log.info("Pick instruction updated successfully - pickId: {}, isComplete: {}, totalQty: {}, processedQty: {}, remainingQty: {}", 
                    pickId, 
                    response.getIsComplete(),
                    response.getTotalQty(),
                    response.getProcessedQty(),
                    response.getRemainingQty());

            // Return true if pick instruction is now complete (all items picked)
            return response.getIsComplete();

        } catch (Exception e) {
            log.error("Failed to call Butler Core gRPC for pick instruction update - pickId: {}, transactionId: {}", 
                    pickId, transactionId, e);
            throw new RuntimeException("Butler Core gRPC call failed: " + e.getMessage(), e);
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
}