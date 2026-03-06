package com.temporallearn.spring_temporal.activities;

public class PITransacationProcessingStep extends TransacationProcessingStep {
    
    @Override
    public IContext process(IContext context) {
        // Convert pi transaction to itempickedkdeep transaction data
        super.process(context);
        return context;
    }

}
