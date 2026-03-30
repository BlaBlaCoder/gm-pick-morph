package com.temporallearn.spring_temporal.activities;

import java.util.Map;

import org.springframework.stereotype.Component;

import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;

@Component
@ActivityInterface
public class Executions3 implements Executions {
    
    @Override
    @ActivityMethod
    public boolean canExecute(Map<String, Object>context) {
    System.out.println("Inside Executions3 canExecute with context: " + context);
    return true;
    }

    @Override
    @ActivityMethod
    public Map<String,  Object> execute(Map<String, Object> context) {
    System.out.println("Inside Executions3 execute with context: " + context);
     // Poll until validation_object is set, heartbeating to keep the activity alive
    while (context.get("transaction_object") == null || ((java.util.List<?>) context.get("transaction_object")).isEmpty()) {
        Activity.getExecutionContext().heartbeat("waiting for transaction_object");
        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while waiting for validation_object", e);
        }
    }
    // Add some dummy data to the context to simulate execution
    context.put("Executions3", Map.of("status", "executed", "timestamp", System.currentTimeMillis()));
    return context;
    }
    
}
