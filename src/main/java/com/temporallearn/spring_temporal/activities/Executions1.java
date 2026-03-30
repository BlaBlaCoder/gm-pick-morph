package com.temporallearn.spring_temporal.activities;

import java.util.Map;

import org.springframework.stereotype.Component;

import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;

@Component
@ActivityInterface
public class Executions1 implements Executions {

    @Override
    @ActivityMethod
    public boolean canExecute(Map<String, Object> context) {
    System.out.println("Inside Executions1 canExecute with context: " + context);
    return true;
    }

    @Override
    @ActivityMethod
    public Map<String,  Object> execute(Map<String, Object> context) {
    System.out.println("Inside Executions1 execute with context: " + context);
    // Add some dummy data to the context to simulate execution
    context.put("pickinstr", "dummy_pick_instruction");
    return context;
    }
    
}
