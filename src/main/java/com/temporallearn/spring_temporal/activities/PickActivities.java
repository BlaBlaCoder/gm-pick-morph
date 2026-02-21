package com.temporallearn.spring_temporal.activities;

import com.temporallearn.spring_temporal.dto.PickInstruction;
import com.temporallearn.spring_temporal.dto.TransactionUpdate;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;

@ActivityInterface
public interface PickActivities {

    @ActivityMethod
    void publishOrderToKafka(PickInstruction instruction);

    @ActivityMethod
    boolean updatePickInstruction(String pickId, String transactionId);

    @ActivityMethod
    void markPickInstructionComplete(String pickId);

    @ActivityMethod
    void markPickInstructionFailed(String pickId, String transactionId, String failureReason);

    @ActivityMethod
    void sendTransactionKafkaEvent(TransactionUpdate transactionUpdate);

    @ActivityMethod
    boolean processTransactionUpdate(String pickId, TransactionUpdate transactionUpdate);
}