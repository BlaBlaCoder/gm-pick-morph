package com.temporallearn.spring_temporal.activities;

import com.temporallearn.spring_temporal.dto.PickInstruction;
import com.temporallearn.spring_temporal.dto.TransactionUpdate;
import com.temporallearn.spring_temporal.dto.UpdatePickInstructionDto;
import com.temporallearn.spring_temporal.dto.UpdatePickInstructionResult;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import jakarta.persistence.ExcludeDefaultListeners;

@ActivityInterface
public interface PickActivities {

    @ActivityMethod
    IContext execute(IContext context);

    @ActivityMethod
    void publishOrderToKafka(PickInstruction instruction);

    /**
     * Update pick instruction via Butler Core gRPC with the full DTO payload.
     * Returns a classified result so the workflow can decide:
     * - success → continue
     * - retriable error → republish order to Kafka and go back to listening
     * - non-retriable error → mark failure locally and in Butler Core
     *
     * @param dto the UpdatePickInstructionDto with all pick update fields
     * @return UpdatePickInstructionResult with status, error code, and retriable flag
     */
    @ActivityMethod
    UpdatePickInstructionResult updatePickInstruction(UpdatePickInstructionDto dto);

    /**
     * Check whether a pick instruction is complete by querying Butler Core.
     *
     * @param pickId the pick instruction ID
     * @return true if the pick instruction is complete
     */
    @ActivityMethod
    boolean isPickInstructionComplete(String pickId);

    @ActivityMethod
    void markPickInstructionComplete(String pickId);

    @ActivityMethod
    void markPickInstructionFailed(String pickId, String transactionId, String failureReason);

    /**
     * Mark the pick instruction as failed in Butler Core (external service).
     * Called when a non-retriable error is received so both internal and external
     * systems are in sync.
     *
     * @param pickId        the pick instruction ID
     * @param errorCode     the error code that caused the failure
     * @param errorMessage  description of the error
     */
    @ActivityMethod
    void markFailureInButlerCore(String pickId, String errorCode, String errorMessage);

    @ActivityMethod
    void sendTransactionKafkaEvent(TransactionUpdate transactionUpdate);

    @ActivityMethod
    boolean processTransactionUpdate(String pickId, TransactionUpdate transactionUpdate);

    /**
     * Cleanup and validation invoked when workflow is closing.
     * Verifies that the internal status and Butler Core external status are consistent.
     *
     * @param pickId         the pick instruction ID
     * @param internalStatus the final status determined by the workflow (e.g. "COMPLETED", "FAILED", "CANCELLED")
     * @param failureReason  optional reason if the workflow ended in failure/cancellation
     */
    @ActivityMethod
    void onWorkflowComplete(String pickId, String internalStatus, String failureReason);
}
