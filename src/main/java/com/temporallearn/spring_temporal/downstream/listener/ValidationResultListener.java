package com.temporallearn.spring_temporal.downstream.listener;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.temporallearn.spring_temporal.dto.ValidationResult;
import com.temporallearn.spring_temporal.workflow.PickInstructionWorkflow;

import io.temporal.client.WorkflowClient;
import io.temporal.serviceclient.WorkflowServiceStubs;

@Service
public class ValidationResultListener {

    @Autowired
    private WorkflowServiceStubs serviceStubs;

    /**
     * Listens for validation results from the downstream system.
     * When a result is received, it signals the waiting workflow.
     */
    @KafkaListener(topics = "validation-results-topic", groupId = "validation-consumer-group")
    public void listen(ValidationResult result) {
        System.out.println("Received validation result for Order ID: " + result.getOrderId());
        
        WorkflowClient workflowClient = WorkflowClient.newInstance(serviceStubs);
        
        // Get a stub for the existing workflow using the workflow ID
        // The workflow ID must match the one used when starting the workflow
        String workflowId = "Order_workflow_" + result.getOrderId();
        
        PickInstructionWorkflow workflow = workflowClient.newWorkflowStub(
            PickInstructionWorkflow.class,
            workflowId
        );
        
        // Send the signal to the waiting workflow
        workflow.onValidationResult(result);
        System.out.println("Sent validation signal to workflow: " + workflowId);
    }
}
