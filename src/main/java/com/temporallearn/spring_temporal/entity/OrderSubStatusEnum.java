package com.temporallearn.spring_temporal.entity;

public enum OrderSubStatusEnum {

    // pending substatuses
    PENDING(OrderStatusEnum.PENDING),
    PALLETIZING(OrderStatusEnum.PENDING),
    PALLETIZED(OrderStatusEnum.PENDING),
    PICKING(OrderStatusEnum.PENDING),
    PICKED(OrderStatusEnum.PENDING),
    PARTIAL_PICKING(OrderStatusEnum.PENDING),
    EXCEPTION(OrderStatusEnum.PENDING),

    // complete substatuses
    CANCELLED(OrderStatusEnum.COMPLETE),
    DONE(OrderStatusEnum.COMPLETE),

    // failed substatuses
    ABANDONED(OrderStatusEnum.FAILED),
    MISSING(OrderStatusEnum.FAILED),
    DAMAGED(OrderStatusEnum.FAILED);

    private final OrderStatusEnum parentStatus;

    OrderSubStatusEnum(OrderStatusEnum parentStatus) {
        this.parentStatus = parentStatus;
    }

    public OrderStatusEnum getParentStatus() {
        return parentStatus;
    }

    public boolean belongsTo(OrderStatusEnum status) {
        return this.parentStatus == status;
    }
}
