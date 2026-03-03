package com.temporallearn.spring_temporal.dto;

import lombok.Data;

@Data
public class ValidationResult {
    private String pickId;               // Pick Instruction ID — used to route signal to the correct workflow
    private String transactionId;        // Received from downstream
    private boolean success;             // True if validated
}
