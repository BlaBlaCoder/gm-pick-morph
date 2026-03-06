package com.temporallearn.spring_temporal.config.temporal;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.temporallearn.spring_temporal.activities.PickActivitiesImpl;
import com.temporallearn.spring_temporal.workflow.PickInstructionWorkflowImpl;

import io.temporal.client.WorkflowClient;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import io.temporal.worker.Worker;
import io.temporal.worker.WorkerFactory;

@Configuration
public class TemporalConfig {
	
	@Value("${temporal.service.address:127.0.0.1:7233}")
	private String temporalServiceAddress;
	
	@Bean
    public WorkflowServiceStubs workflowServiceStubs() {
        return WorkflowServiceStubs.newServiceStubs(
            WorkflowServiceStubsOptions.newBuilder()
                .setTarget(temporalServiceAddress)
                .build()
        );
    }

    @Bean
    public WorkflowClient workflowClient(WorkflowServiceStubs serviceStubs) {
        return WorkflowClient.newInstance(serviceStubs);
    }

    @Bean
    public WorkerFactory workerFactory(WorkflowClient workflowClient) {
        return WorkerFactory.newInstance(workflowClient);
    }
    
    @Bean
    public Worker pickWorker(WorkerFactory factory, PickActivitiesImpl activities) {
        Worker worker = factory.newWorker("PICK_INSTRUCTION_QUEUE");

        // Tell Temporal to handle the creation of the Workflow instances
        worker.registerWorkflowImplementationTypes(PickInstructionWorkflowImpl.class);

        // Activities ARE Spring Beans, so we register the instance
        worker.registerActivitiesImplementations(activities);

        // Start the worker factory to begin polling for tasks
        factory.start();

        return worker;
    }

}
