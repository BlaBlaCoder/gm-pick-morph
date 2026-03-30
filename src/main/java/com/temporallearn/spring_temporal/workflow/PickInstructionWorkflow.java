package com.temporallearn.spring_temporal.workflow;

import com.temporallearn.spring_temporal.dto.PickInstruction;
import com.temporallearn.spring_temporal.dto.TransactionUpdate;
import com.temporallearn.spring_temporal.dto.ValidationResult;

import io.temporal.workflow.SignalMethod;

//import com.temporallearn.spring_temporal.dto.TravelRequest;

import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

@WorkflowInterface
public interface PickInstructionWorkflow {
    @WorkflowMethod
    void startWorkflow(PickInstruction instruction);

    @SignalMethod
    void onValidationResult(ValidationResult result);

    @SignalMethod
    void onTransactionUpdate(TransactionUpdate transactionUpdate);
}