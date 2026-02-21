package com.temporallearn.spring_temporal.downstream.listener;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.temporallearn.spring_temporal.dto.TransactionUpdate;
import com.temporallearn.spring_temporal.workflow.PickInstructionWorkflow;

import io.temporal.client.WorkflowClient;
import io.temporal.serviceclient.WorkflowServiceStubs;

@Service
public class TransactionUpdateListener {

    @Autowired
    private WorkflowServiceStubs serviceStubs;

    /**
     * Listens for transaction updates from the downstream system.
     * Multiple transaction updates can be received for a single pick instruction.
     * When an update is received, it signals the waiting workflow.
     */
    @KafkaListener(topics = "transaction-updates-topic", groupId = "transaction-consumer-group")
    public void listen(TransactionUpdate transactionUpdate) {
        System.out.println("Received transaction update for Pick ID: " + transactionUpdate.getPickId() 
                + ", Transaction ID: " + transactionUpdate.getTransactionId());
        
        WorkflowClient workflowClient = WorkflowClient.newInstance(serviceStubs);
        
        // Get a stub for the existing workflow using the workflow ID
        // The workflow ID must match the one used when starting the workflow
        String workflowId = "Order_workflow_" + transactionUpdate.getPickId();
        
        PickInstructionWorkflow workflow = workflowClient.newWorkflowStub(
            PickInstructionWorkflow.class,
            workflowId
        );
        
        // Send the signal to the waiting workflow
        workflow.onTransactionUpdate(transactionUpdate);
        System.out.println("Sent transaction update signal to workflow: " + workflowId);
    }
}
