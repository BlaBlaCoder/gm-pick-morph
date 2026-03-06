package com.temporallearn.spring_temporal.entity;

public enum TransactionStatusEnum {
    CREATED,
    PALLETIZING,
    PALLETIZED,
    PICKING,
    PICKED,
    COMPLETED,
    FAILED,
    MISSING,
    DAMAGED;

    public boolean isTerminal() {
        return this == COMPLETED || this == FAILED || this == MISSING || this == DAMAGED;
    }

    public boolean isFailure() {
        return this == FAILED || this == MISSING || this == DAMAGED;
    }
}
