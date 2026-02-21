package com.temporallearn.spring_temporal.config;

import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import com.temporallearn.spring_temporal.activities.PickActivitiesImpl;
import com.temporallearn.spring_temporal.workflow.PickInstructionWorkflowImpl;

import io.temporal.client.WorkflowClient;
import io.temporal.worker.Worker;
import io.temporal.worker.WorkerFactory;

@Component
public class TemporalWorkerRunner {

//    private final WorkerFactory workerFactory;
//
//    // Spring will inject these AFTER they are fully created in TemporalConfig
//    public TemporalWorkerRunner(WorkerFactory workerFactory) {
//        this.workerFactory = workerFactory;
//    }
//
//    @EventListener(ApplicationReadyEvent.class)
//    public void init() {
//		Worker worker = workerFactory.newWorker("PickInstruction_Task_Queue");
//		worker.registerWorkflowImplementationTypes(PickInstructionWorkflowImpl.class);
//		worker.registerActivitiesImplementations(new PickActivitiesImpl());
//		workerFactory.start();
//    }
}