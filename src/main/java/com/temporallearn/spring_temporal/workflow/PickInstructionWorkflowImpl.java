package com.temporallearn.spring_temporal.workflow;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;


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

        try {
            // 1. Logic: Transform & Publish
            activities.publishOrderToKafka(instruction);

            // 2. TEMPORAL PART: The workflow halts here.
            // No CPU is used. It waits for the 'onValidationResult' signal.
            Workflow.await(() -> validationResult != null);

            if (!validationResult.isSuccess()) {
                //call upstream notification to mark PI as failed and wait for response
                finalStatus = "FAILED";
                finalFailureReason = "Validation failed";
                return; // Workflow ends → finally runs onWorkflowComplete
            }

            // 3a. Check completion status via separate RPC (response no longer contains isComplete)
            boolean isComplete = activities.isPickInstructionComplete(instruction.getPickId());

            if (isComplete) {
                activities.markPickInstructionComplete(instruction.getPickId());
                finalStatus = "COMPLETED";
                return; // Already complete → finally runs onWorkflowComplete
            }

            // 4. Continue processing multiple transaction update signals
            while (!workflowComplete) {
                System.out.println("Workflow waiting for transaction updates for Pick ID: " + instruction.getPickId());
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
                            System.out.println("CANCEL command received for Pick ID: " + instruction.getPickId());
                            activities.markPickInstructionFailed(instruction.getPickId(),
                                    transactionUpdate.getTransactionId(),
                                    "Cancelled: " + transactionUpdate.getAdditionalInfo());
                            finalStatus = "CANCELLED";
                            finalFailureReason = "Cancelled: " + transactionUpdate.getAdditionalInfo();
                            workflowComplete = true;
                            break;

                        case "COMPLETE":
                            System.out.println("COMPLETE command received for Pick ID: " + instruction.getPickId());
                            activities.markPickInstructionComplete(instruction.getPickId());
                            finalStatus = "COMPLETED";
                            workflowComplete = true;
                            break;

                        case "RETRY":
                            System.out.println("RETRY command received for Pick ID: " + instruction.getPickId());
                            activities.publishOrderToKafka(instruction);
                            break;

                        case "UPDATE":
                        default:
                            // Handle FAILED transaction from downstream — end workflow
                            if ("FAILED".equals(transactionUpdate.getStatus())) {
                                System.out.println("Transaction FAILED for Pick ID: " + instruction.getPickId()
                                        + ", Transaction ID: " + transactionUpdate.getTransactionId());
                                activities.markPickInstructionFailed(instruction.getPickId(),
                                        transactionUpdate.getTransactionId(),
                                        transactionUpdate.getAdditionalInfo());
                                finalStatus = "FAILED";
                                finalFailureReason = transactionUpdate.getAdditionalInfo();
                                workflowComplete = true;
                                break;
                            }

                            // Call Butler Core to update pick instruction
                            UpdatePickInstructionDto updateDto1 = buildUpdateDto(instruction, transactionUpdate);
                            UpdatePickInstructionResult updateResult = activities.updatePickInstruction(updateDto1);
                            System.out.println("Pick instruction update result - status: " + updateResult.getStatus()
                                    + ", success: " + updateResult.isSuccess()
                                    + ", retriable: " + updateResult.isRetriable()
                                    + ", errorCode: " + updateResult.getErrorCode());

                            if (!updateResult.isSuccess()) {
                                if (updateResult.isRetriable()) {
                                    // RETRIABLE ERROR: republish Kafka order event and go back to listening
                                    System.out.println("RETRIABLE error from Butler Core for Pick ID: "
                                            + instruction.getPickId()
                                            + " [" + updateResult.getErrorCode() + ": " + updateResult.getMessage()
                                            + "] — republishing order to Kafka and continuing to listen");
                                    activities.publishOrderToKafka(instruction);
                                    // Don't set workflowComplete — continue the while loop to wait for next update
                                    break;
                                } else {
                                    // NON-RETRIABLE ERROR: mark failure internally and in Butler Core
                                    System.out.println("NON-RETRIABLE error from Butler Core for Pick ID: "
                                            + instruction.getPickId()
                                            + " [" + updateResult.getErrorCode() + ": " + updateResult.getMessage()
                                            + "] — marking failure in both services");
                                    activities.markPickInstructionFailed(instruction.getPickId(),
                                            transactionUpdate.getTransactionId(),
                                            "Butler Core error [" + updateResult.getErrorCode() + "]: "
                                                    + updateResult.getMessage());
                                    activities.markFailureInButlerCore(instruction.getPickId(),
                                            updateResult.getErrorCode(),
                                            updateResult.getMessage());
                                    finalStatus = "FAILED";
                                    finalFailureReason = "Non-retriable Butler Core error ["
                                            + updateResult.getErrorCode() + "]: " + updateResult.getMessage();
                                    workflowComplete = true;
                                    break;
                                }
                            }

                            // SUCCESS — process the transaction update
                            boolean txComplete = activities.processTransactionUpdate(
                                instruction.getPickId(),
                                transactionUpdate
                            );

                            if (txComplete || "COMPLETED".equals(transactionUpdate.getStatus())) {
                                System.out.println("Transaction COMPLETED for Pick ID: " + instruction.getPickId());
                                activities.markPickInstructionComplete(instruction.getPickId());
                                finalStatus = "COMPLETED";
                                workflowComplete = true;
                                break;
                            }

                            // IN_PROGRESS — go back to listening for more updates
                            System.out.println("Transaction IN_PROGRESS for Pick ID: " + instruction.getPickId()
                                    + ", waiting for more updates...");
                            break;
                    }

                    if (workflowComplete) {
                        break;
                    }
                }
            }
        } finally {
            // Cleanup and validation — always runs regardless of how the workflow exits
            System.out.println("Running onWorkflowComplete for Pick ID: " + instruction.getPickId()
                    + " — finalStatus: " + finalStatus);
            activities.onWorkflowComplete(instruction.getPickId(), finalStatus, finalFailureReason);
            System.out.println("Workflow ended for Pick ID: " + instruction.getPickId());
        }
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
     * Build UpdatePickInstructionDto from PickInstruction and TransactionUpdate.
     * PickInstruction provides PPS-related static data.
     * TransactionUpdate provides transaction-specific picked item data.
     */
    private UpdatePickInstructionDto buildUpdateDto(PickInstruction instruction, TransactionUpdate txUpdate) {
        UpdatePickInstructionDto.UpdatePickInstructionDtoBuilder builder = UpdatePickInstructionDto.builder()
                .orderId(instruction.getOrderId())
                .transactionId(txUpdate.getTransactionId())
                .ppsId(instruction.getPpsId())
                .ppsPoint(instruction.getPpsPoint())
                .seatName(instruction.getSeatName())
                .slotref(txUpdate.getSlotref() != null ? txUpdate.getSlotref() : instruction.getSlotref())
                .userLoggedIn(instruction.getUserLoggedIn())
                .isMarkedContainerScanned(instruction.isMarkedContainerScanned());

        // ppsbinId comes from transaction update (not known at workflow start)
        if (txUpdate.getPpsbinId() != null) {
            builder.ppsbinId(UpdatePickInstructionDto.PpsBinIdDto.builder()
                    .ppsId(txUpdate.getPpsbinId().getPpsId())
                    .binId(txUpdate.getPpsbinId().getBinId() != null ? txUpdate.getPpsbinId().getBinId() : "")
                    .build());
        }

        // Map picked item info from TransactionUpdate
        if (txUpdate.getPickedItemInfoList() != null) {
            builder.pickedItemInfoList(
                txUpdate.getPickedItemInfoList().stream()
                    .map(this::mapPickedItemInfo)
                    .collect(java.util.stream.Collectors.toList())
            );
        }

        // Map node picked details from TransactionUpdate
        if (txUpdate.getNodePickedDetails() != null) {
            builder.nodePickedDetails(
                txUpdate.getNodePickedDetails().stream()
                    .map(this::mapNodePickDetails)
                    .collect(java.util.stream.Collectors.toList())
            );
        }

        // Map other fields from TransactionUpdate
        if (txUpdate.getPpsbinList() != null) {
            builder.ppsbinList(txUpdate.getPpsbinList());
        }
        if (txUpdate.getChecklists() != null) {
            builder.checklists(txUpdate.getChecklists());
        }
        if (txUpdate.getCarrierInfo() != null) {
            builder.carrierInfo(mapCarrierInfo(txUpdate.getCarrierInfo()));
        }
        if (txUpdate.getIrtBinSerial() != null) {
            builder.irtBinSerial(txUpdate.getIrtBinSerial());
        }
        if (txUpdate.getDestBarcode() != null) {
            builder.destBarcode(txUpdate.getDestBarcode());
        }
        if (txUpdate.getDestRollcageBarcode() != null) {
            builder.destRollcageBarcode(txUpdate.getDestRollcageBarcode());
        }
        if (txUpdate.getBarcodeDataScanned() != null) {
            builder.barcodeDataScanned(txUpdate.getBarcodeDataScanned());
        }
        if (txUpdate.getDanglingArea() != null) {
            builder.danglingArea(txUpdate.getDanglingArea());
        }

        return builder.build();
    }

    private UpdatePickInstructionDto.PickedItemInfoDto mapPickedItemInfo(TransactionUpdate.PickedItemInfo src) {
        UpdatePickInstructionDto.PickedItemInfoDto.PickedItemInfoDtoBuilder builder =
            UpdatePickInstructionDto.PickedItemInfoDto.builder()
                .tpid(src.getTpid())
                .uom(src.getUom())
                .itemUid(src.getItemUid())
                .pickInstructionIds(src.getPickInstructionIds())
                .pickedQty(src.getPickedQty());

        if (src.getException() != null) {
            builder.exception(UpdatePickInstructionDto.ExceptionDataDto.builder()
                .missing(src.getException().getMissing())
                .unscannable(src.getException().getUnscannable())
                .physicallyDamaged(src.getException().getPhysicallyDamaged())
                .checklistException(src.getException().getChecklistException())
                .build());
        }

        return builder.build();
    }

    private UpdatePickInstructionDto.NodePickDetailsDto mapNodePickDetails(TransactionUpdate.NodePickDetails src) {
        UpdatePickInstructionDto.NodePickDetailsDto.NodePickDetailsDtoBuilder builder =
            UpdatePickInstructionDto.NodePickDetailsDto.builder()
                .id(src.getId())
                .type(src.getType());

        if (src.getChildren() != null) {
            builder.children(
                src.getChildren().stream()
                    .map(this::mapNodePickDetails)
                    .collect(java.util.stream.Collectors.toList())
            );
        }

        if (src.getDetails() != null) {
            builder.details(UpdatePickInstructionDto.NodePickDetailsInfoDto.builder()
                .quantity(src.getDetails().getQuantity())
                .transactionType(src.getDetails().getTransactionType())
                .barcodeReferences(src.getDetails().getBarcodeReferences())
                .build());
        }

        return builder.build();
    }

    private UpdatePickInstructionDto.CarrierInfoDto mapCarrierInfo(TransactionUpdate.CarrierInfo src) {
        return UpdatePickInstructionDto.CarrierInfoDto.builder()
            .type(src.getType())
            .carrierType(src.getCarrierType())
            .barcode(src.getBarcode())
            .build();
    }
}
