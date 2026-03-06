package com.temporallearn.spring_temporal.workflow;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import com.temporallearn.spring_temporal.activities.IContext;
import com.temporallearn.spring_temporal.activities.PickActivities;
import com.temporallearn.spring_temporal.dto.PickInstruction;
import com.temporallearn.spring_temporal.dto.TransactionUpdate;
import com.temporallearn.spring_temporal.dto.UpdatePickInstructionDto;
import com.temporallearn.spring_temporal.dto.UpdatePickInstructionResult;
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

    // Tracked final status for onWorkflowComplete cleanup
    private String finalStatus = "UNKNOWN";
    private String finalFailureReason = null;

    @Override
    public void startWorkflow(PickInstruction instruction) {
        System.out.println("Workflow started for Pick ID: " + instruction.getPickId());
        IContext context = new IContext().setInstruction(instruction);
        activities.execute(context); // Initial context can be null or a new object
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

    /**
     * Build UpdatePickInstructionDto from PickInstruction with all required fields
     * including ppsbinId that Butler Core validates.
     */
    private UpdatePickInstructionDto buildUpdateDto(PickInstruction instruction, String transactionId) {
        return UpdatePickInstructionDto.builder()
                .orderId(instruction.getPickId())
                .transactionId(transactionId)
                .ppsId(instruction.getPpsId())
                .ppsbinId(UpdatePickInstructionDto.PpsBinIdDto.builder()
                        .ppsId(instruction.getPpsId())
                        .binId(instruction.getBinId() != null ? instruction.getBinId() : "")
                        .build())
                .ppsPoint(instruction.getPpsPoint())
                .seatName(instruction.getSeatName())
                .slotref(instruction.getSlotref())
                .userLoggedIn(instruction.getUserLoggedIn())
                .isMarkedContainerScanned(instruction.isMarkedContainerScanned())
                .build();
    }
}
