package com.temporallearn.spring_temporal.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * DTO for transaction update signals sent to the Temporal workflow.
 * Contains both workflow control fields (command, status) and
 * pick instruction data fields needed by Butler Core gRPC.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TransactionUpdate {
    // Workflow control fields
    private String pickId;
    private String transactionId;
    private String command;          // e.g., "UPDATE", "CANCEL", "COMPLETE", "RETRY"
    private String transactionType;  // e.g., "PICK", "DROP", "SCAN"
    private String status;           // e.g., "IN_PROGRESS", "COMPLETED", "FAILED"
    private String timestamp;
    private String additionalInfo;

    // Pick instruction data fields for Butler Core gRPC
    private PpsBinId ppsbinId;
    private List<PickedItemInfo> pickedItemInfoList;
    private List<NodePickDetails> nodePickedDetails;
    private String slotref;
    private List<String> ppsbinList;
    private List<String> checklists;
    private CarrierInfo carrierInfo;
    private String irtBinSerial;
    private String destBarcode;
    private String destRollcageBarcode;
    private String barcodeDataScanned;
    private String danglingArea;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class PpsBinId {
        private int ppsId;
        private String binId;
    }

    // Nested DTOs for picked item information
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class PickedItemInfo {
        private ExceptionData exception;
        private int tpid;
        private String uom;
        private String itemUid;
        private List<String> pickInstructionIds;
        private int pickedQty;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ExceptionData {
        private int missing;
        private int unscannable;
        private int physicallyDamaged;
        private int checklistException;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class NodePickDetails {
        private String id;
        private String type;
        private List<NodePickDetails> children;
        private NodePickDetailsInfo details;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class NodePickDetailsInfo {
        private int quantity;
        private String transactionType;
        private List<String> barcodeReferences;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class CarrierInfo {
        private String type;
        private String carrierType;
        private String barcode;
    }
}
