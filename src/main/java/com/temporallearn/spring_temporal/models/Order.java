package com.temporallearn.spring_temporal.models;

import java.util.List;
import java.util.Map;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class Order {
    private String orderId; // This is the pickinstruction id
    private Map<String, Object> metadata; // Additional metadata about the order
    private List<OrderLine> orderLines;
}