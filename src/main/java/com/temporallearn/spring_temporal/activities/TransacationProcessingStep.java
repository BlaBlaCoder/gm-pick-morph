package com.temporallearn.spring_temporal.activities;

public class TransacationProcessingStep implements IFlowStep {

    @Override
    public IContext Validate(IContext context) {
        // Implement validation logic here
        return context;
    }

    @Override
    public IContext process(IContext context) {
        // item_picked_kdeep transaction row
        //GRPCcalls
        return context;
    }

    @Override
    public IContext postprocess(IContext context) {
        // Implement post-processing logic here
        return context;
    }

}
