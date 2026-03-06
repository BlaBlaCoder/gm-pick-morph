package com.temporallearn.spring_temporal.activities;

import com.temporallearn.spring_temporal.dto.PickInstruction;

public class IContext {
    private PickInstruction instruction;

    public IContext setInstruction(PickInstruction instruction) {
        this.instruction = instruction;
        return this;
    }

    public PickInstruction getInstruction() {
        // TODO Auto-generated method stub
        return instruction;
    }
}
