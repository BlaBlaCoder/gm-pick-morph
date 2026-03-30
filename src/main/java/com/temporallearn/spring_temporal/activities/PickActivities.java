package com.temporallearn.spring_temporal.activities;

import java.util.Map;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;

@ActivityInterface
public interface PickActivities {

    @ActivityMethod
    void execute(Map<String,Object> context);

}
