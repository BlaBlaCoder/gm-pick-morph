package com.temporallearn.spring_temporal.activities;

import com.temporallearn.spring_temporal.dto.PickInstruction;
import com.temporallearn.spring_temporal.dto.TransactionUpdate;
import com.temporallearn.spring_temporal.dto.UpdatePickInstructionDto;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;

@ActivityInterface
public interface PickActivities {

    @ActivityMethod
    void publishOrderToKafka(PickInstruction instruction);

    /**
     * Update pick instruction via Butler Core gRPC with the full DTO payload.
     *
     * @param dto the UpdatePickInstructionDto with all pick update fields
     * @return the status string returned by Butler Core (e.g. "SUCCESS", "FAILURE")
     */
    @ActivityMethod
    String updatePickInstruction(UpdatePickInstructionDto dto);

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

    @ActivityMethod
    void sendTransactionKafkaEvent(TransactionUpdate transactionUpdate);

    @ActivityMethod
    boolean processTransactionUpdate(String pickId, TransactionUpdate transactionUpdate);
}
