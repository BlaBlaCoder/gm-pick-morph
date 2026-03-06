package com.temporallearn.spring_temporal.activities;

import io.temporal.activity.ActivityMethod;

public interface IFlowStep {

        @ActivityMethod
    IContext Validate(IContext context);

    @ActivityMethod
    IContext process(IContext context);
 
    @ActivityMethod
    IContext postprocess(IContext context);

    
}
