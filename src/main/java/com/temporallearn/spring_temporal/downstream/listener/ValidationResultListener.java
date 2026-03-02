package com.temporallearn.spring_temporal.downstream.listener;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.temporallearn.spring_temporal.dto.ValidationResult;
import com.temporallearn.spring_temporal.workflow.PickInstructionWorkflow;

import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowNotFoundException;
import io.temporal.serviceclient.WorkflowServiceStubs;

/**
 * Kafka listener for order validation results.
 *
 * Consumes messages from "validation-results-topic" published by:
 *   - POST /Order/validate  (via PickWorkflowController)
 *   - Any external validation system publishing ValidationResult JSON to the topic
 *
 * On receipt, signals the running Temporal workflow so it can proceed
 * past the validation wait point.
 */
@Service
public class ValidationResultListener {

    private static final Logger log = LoggerFactory.getLogger(ValidationResultListener.class);

    @Autowired
    private WorkflowServiceStubs serviceStubs;

    @Autowired
    private ObjectMapper objectMapper;

    /**
     * Listens for validation results from the downstream system.
     * When a result is received, it signals the waiting Temporal workflow.
     *
     * containerFactory = "jsonKafkaListenerContainerFactory" ensures
     * JSON deserialization into ValidationResult DTO.
     */
    @KafkaListener(
            topics = "validation-results-topic",
            groupId = "validation-consumer-group",
            containerFactory = "jsonKafkaListenerContainerFactory"
    )
    public void listen(@Payload String payload) {
        ValidationResult result;
        try {
            result = objectMapper.readValue(payload, ValidationResult.class);
        } catch (Exception e) {
            log.error("Failed to deserialize ValidationResult from Kafka message: {}", e.getMessage());
            return;
        }

        log.info("Received validation result | orderId: {} | transactionId: {} | success: {}",
                result.getOrderId(),
                result.getTransactionId(),
                result.isSuccess());

        String workflowId = "Order_workflow_" + result.getOrderId();

        try {
            WorkflowClient workflowClient = WorkflowClient.newInstance(serviceStubs);

            PickInstructionWorkflow workflow = workflowClient.newWorkflowStub(
                    PickInstructionWorkflow.class,
                    workflowId
            );

            workflow.onValidationResult(result);

            log.info("Validation result signal sent successfully to workflow: {} | success: {}",
                    workflowId, result.isSuccess());

        } catch (WorkflowNotFoundException e) {
            log.error("Workflow not found for workflowId: {}. Validation result dropped. orderId: {}",
                    workflowId, result.getOrderId());
        } catch (Exception e) {
            log.error("Failed to send validation result signal to workflow: {} | error: {}",
                    workflowId, e.getMessage(), e);
        }
    }
}
