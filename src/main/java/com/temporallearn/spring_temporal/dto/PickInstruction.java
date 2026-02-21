package com.temporallearn.spring_temporal.dto;

import java.util.List;

import lombok.Data;

@Data
public class PickInstruction {
    private String pickId;               // Used as WorkflowId and OrderId
    private String item;
    private String tpid;
    private List<String> scannableBarcodes;
    private String pickLocation;
    private String dropLocation;
    private String uom;
    private int qty;
}