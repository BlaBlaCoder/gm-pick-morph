package com.temporallearn.spring_temporal.downstream.listener;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.temporallearn.spring_temporal.dto.TransactionUpdate;
import com.temporallearn.spring_temporal.workflow.PickInstructionWorkflow;

import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowNotFoundException;
import io.temporal.serviceclient.WorkflowServiceStubs;

/**
 * Kafka listener for transaction updates.
 *
 * Consumes messages from "transaction-updates-topic" published by:
 *   - POST /Order/transaction-update  (via PickWorkflowController)
 *   - Any external system publishing TransactionUpdate JSON to the topic
 *
 * On receipt, signals the running Temporal workflow so it can process
 * the update (UPDATE, COMPLETE, CANCEL, RETRY commands).
 */
@Service
public class TransactionUpdateListener {

    private static final Logger log = LoggerFactory.getLogger(TransactionUpdateListener.class);

    @Autowired
    private WorkflowServiceStubs serviceStubs;

    @Autowired
    private ObjectMapper objectMapper;

    /**
     * Listens for transaction updates from the downstream system.
     * Multiple updates can arrive for a single pick instruction.
     * Each update signals the waiting Temporal workflow.
     *
     * containerFactory = "jsonKafkaListenerContainerFactory" ensures
     * JSON deserialization into TransactionUpdate DTO.
     */
    @KafkaListener(
            topics = "transaction-updates-topic",
            groupId = "transaction-consumer-group",
            containerFactory = "jsonKafkaListenerContainerFactory"
    )
    public void listen(@Payload String payload) {
        TransactionUpdate transactionUpdate;
        try {
            transactionUpdate = objectMapper.readValue(payload, TransactionUpdate.class);
        } catch (Exception e) {
            log.error("Failed to deserialize TransactionUpdate from Kafka message: {}", e.getMessage());
            return;
        }

        log.info("Received transaction update | pickId: {} | transactionId: {} | command: {} | status: {}",
                transactionUpdate.getPickId(),
                transactionUpdate.getTransactionId(),
                transactionUpdate.getCommand(),
                transactionUpdate.getStatus());

        String workflowId = "Order_workflow_" + transactionUpdate.getPickId();

        try {
            WorkflowClient workflowClient = WorkflowClient.newInstance(serviceStubs);

            PickInstructionWorkflow workflow = workflowClient.newWorkflowStub(
                    PickInstructionWorkflow.class,
                    workflowId
            );

            workflow.onTransactionUpdate(transactionUpdate);

            log.info("Transaction update signal sent successfully to workflow: {} | command: {} | status: {}",
                    workflowId,
                    transactionUpdate.getCommand(),
                    transactionUpdate.getStatus());

        } catch (WorkflowNotFoundException e) {
            log.error("Workflow not found for workflowId: {}. Transaction update dropped. transactionId: {}",
                    workflowId, transactionUpdate.getTransactionId());
        } catch (Exception e) {
            log.error("Failed to send transaction update signal to workflow: {} | error: {}",
                    workflowId, e.getMessage(), e);
        }
    }
}
