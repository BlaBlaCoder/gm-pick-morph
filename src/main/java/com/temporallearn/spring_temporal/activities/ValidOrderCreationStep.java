package com.temporallearn.spring_temporal.activities;

public class ValidOrderCreationStep  implements IFlowStep {

    @Override
    public IContext Validate(IContext context) {
        // Implement validation logic here
        return context;
    }

    @Override
    public IContext process(IContext context) {

        // Implement processing logic here, e.g., validate order details
        return context;
    }

    @Override
    public IContext postprocess(IContext context) {
        // Implement post-processing logic here
        return context;
    }

}
