package com.temporallearn.spring_temporal.workflow;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;


import com.temporallearn.spring_temporal.activities.PickActivities;
import com.temporallearn.spring_temporal.dto.PickInstruction;
import com.temporallearn.spring_temporal.dto.TransactionUpdate;
import com.temporallearn.spring_temporal.dto.UpdatePickInstructionDto;
import com.temporallearn.spring_temporal.dto.ValidationResult;

import io.temporal.activity.ActivityOptions;
import io.temporal.workflow.Workflow;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class PickInstructionWorkflowImpl implements PickInstructionWorkflow {

    // Activity Stub: How the workflow communicates with the outside world
    private final PickActivities activities = Workflow.newActivityStub(
        PickActivities.class,
        ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofMinutes(5))
            .build()
    );

    private ValidationResult validationResult;
    private final List<TransactionUpdate> pendingTransactionUpdates = new ArrayList<>();
    private boolean workflowComplete = false;

    @Override
    public void startWorkflow(PickInstruction instruction) {
        System.out.println("Workflow started for Pick ID: " + instruction.getPickId());
        
        // 1. Logic: Transform & Publish
        activities.publishOrderToKafka(instruction);
        
        // 2. TEMPORAL PART: The workflow halts here. 
        // No CPU is used. It waits for the 'onValidationResult' signal.
        Workflow.await(() -> validationResult != null);

        if (!validationResult.isSuccess()) {
            //call upstream notification to mark PI as failed and wait for response
            //Mark pick instruction as failed in DB (not implemented here)
            return; // Workflow ends
        }
        
        // Pick instruction save with processing status
        // 3. Update using transaction from initial validation
        UpdatePickInstructionDto updateDto = UpdatePickInstructionDto.builder()
                .orderId(instruction.getPickId())
                .transactionId(validationResult.getTransactionId())
                .build();

        String updateStatus = activities.updatePickInstruction(updateDto);
        System.out.println("Initial pick instruction update status: " + updateStatus);

        // 3a. Check completion status via separate RPC (response no longer contains isComplete)
        boolean isComplete = activities.isPickInstructionComplete(instruction.getPickId());

        if (isComplete) {
            activities.markPickInstructionComplete(instruction.getPickId());
        }

        // 4. Continue processing multiple transaction update signals
        // Loop to handle multiple incoming transaction updates
        while (!workflowComplete) {
            // Wait for transaction updates to arrive
            System.out.println("Workflow woaiting for transaction updates for Pick ID: " + instruction.getPickId());
            Workflow.await(() -> !pendingTransactionUpdates.isEmpty() || workflowComplete);
            System.out.println("Workflow woke up for Pick ID: " + instruction.getPickId() + ", pending updates: " + pendingTransactionUpdates.size());

            if (workflowComplete) {
                break;
            }
            System.out.println("Received signal to process transaction updates for Pick ID: " + instruction.getPickId());

            // Process all pending transaction updates
            while (!pendingTransactionUpdates.isEmpty()) {
                TransactionUpdate transactionUpdate = pendingTransactionUpdates.remove(0);
                
                String command = transactionUpdate.getCommand();
                System.out.println("Processing transaction update - Command: " + command 
                        + ", TransactionId: " + transactionUpdate.getTransactionId() 
                        + ", Status: " + transactionUpdate.getStatus());
                
                // Send Kafka event after getting transaction details
                activities.sendTransactionKafkaEvent(transactionUpdate);
                
                // Handle commands
                switch (command != null ? command.toUpperCase() : "UPDATE") {
                    case "CANCEL":
                        // Cancel the pick instruction
                        System.out.println("CANCEL command received for Pick ID: " + instruction.getPickId());
                        activities.markPickInstructionFailed(instruction.getPickId(), 
                                transactionUpdate.getTransactionId(), 
                                "Cancelled: " + transactionUpdate.getAdditionalInfo());
                        workflowComplete = true;
                        break;
                        
                    case "COMPLETE":
                        // Force complete the pick instruction
                        System.out.println("COMPLETE command received for Pick ID: " + instruction.getPickId());
                        activities.markPickInstructionComplete(instruction.getPickId());
                        workflowComplete = true;
                        break;
                        
                    case "RETRY":
                        // Retry - republish order to downstream
                        System.out.println("RETRY command received for Pick ID: " + instruction.getPickId());
                        activities.publishOrderToKafka(instruction);
                        // Continue waiting for updates
                        break;
                        
                    case "UPDATE":
                    default:
                        // Handle FAILED transaction - end workflow
                        if ("FAILED".equals(transactionUpdate.getStatus())) {
                            System.out.println("Transaction FAILED for Pick ID: " + instruction.getPickId() 
                                    + ", Transaction ID: " + transactionUpdate.getTransactionId());
                            
                            activities.markPickInstructionFailed(instruction.getPickId(), 
                                    transactionUpdate.getTransactionId(), 
                                    transactionUpdate.getAdditionalInfo());
                            
                            workflowComplete = true;
                            break;
                        }
                        
                        // Process the transaction update for success/in-progress
                        boolean txComplete = activities.processTransactionUpdate(
                            instruction.getPickId(), 
                            transactionUpdate
                        );
                        
                        // Handle COMPLETED transaction - end workflow successfully
                        if (txComplete || "COMPLETED".equals(transactionUpdate.getStatus())) {
                            System.out.println("Transaction COMPLETED for Pick ID: " + instruction.getPickId());
                            activities.markPickInstructionComplete(instruction.getPickId());
                            workflowComplete = true;
                            break;
                        }
                        
                        // For IN_PROGRESS or other statuses, continue waiting for more updates
                        System.out.println("Transaction IN_PROGRESS for Pick ID: " + instruction.getPickId() 
                                + ", waiting for more updates...");
                        break;
                }
                
                if (workflowComplete) {
                    break;
                }
            }
        }
        
        System.out.println("Workflow ended for Pick ID: " + instruction.getPickId());
    }

    @Override
    public void onValidationResult(ValidationResult result) {
        // This is triggered by the Kafka Listener (see below)
        System.out.println("Received validation signal: " + result.getTransactionId());
        this.validationResult = result;
    }

    @Override
    public void onTransactionUpdate(TransactionUpdate transactionUpdate) {
        // Handle multiple transaction update signals
        System.out.println("Received transaction update signal: " + transactionUpdate.getTransactionId());
        pendingTransactionUpdates.add(transactionUpdate);
    }
}
