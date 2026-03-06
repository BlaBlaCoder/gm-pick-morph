package com.temporallearn.spring_temporal.entity;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

public enum OrderStatusEnum {
    CREATED,
    PENDING,
    COMPLETE,
    FAILED;

    public List<OrderSubStatusEnum> getValidSubStatuses() {
        return Arrays.stream(OrderSubStatusEnum.values())
                .filter(sub -> sub.getParentStatus() == this)
                .collect(Collectors.toList());
    }
}
