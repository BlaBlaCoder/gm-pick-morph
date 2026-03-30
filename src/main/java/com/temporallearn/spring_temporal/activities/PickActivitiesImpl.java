package com.temporallearn.spring_temporal.activities;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.temporallearn.spring_temporal.dto.PickInstruction;
import com.temporallearn.spring_temporal.dto.TransactionUpdate;
import com.temporallearn.spring_temporal.dto.UpdatePickInstructionDto;
import com.temporallearn.spring_temporal.dto.UpdatePickInstructionResult;
import com.temporallearn.spring_temporal.utils.PickActivityUtils;

import lombok.extern.slf4j.Slf4j;


@Component
@Slf4j
public class PickActivitiesImpl implements PickActivities {

    @Autowired
    List<Executions> executions = new ArrayList<>(){
        {
            add(new Executions1());
            add(new Executions2());
            add(new Executions3());
        }
    };


    // @Autowired
    // private PickActivityUtils pickActivityUtils;

    public void execute(Map<String,  Object> context) {
        for (Executions execution : executions) {
            if (execution.canExecute(context)) {
                Map<String,  Object> context1 = execution.execute(context);
                context = context1;
            }
        }
    }

}
