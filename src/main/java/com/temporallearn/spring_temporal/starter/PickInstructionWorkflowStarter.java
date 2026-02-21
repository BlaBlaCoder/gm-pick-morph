package com.temporallearn.spring_temporal.starter;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.temporallearn.spring_temporal.dto.PickInstruction;
import com.temporallearn.spring_temporal.workflow.PickInstructionWorkflow;

import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowExecutionAlreadyStarted;
import io.temporal.client.WorkflowOptions;
import io.temporal.serviceclient.WorkflowServiceStubs;

@Component
public class PickInstructionWorkflowStarter {
    @Autowired
	private WorkflowServiceStubs serviceStubs;
	public void startWorkflow(PickInstruction pickInstruction) {
		// Create a WorkflowClient
		WorkflowClient workflowClient = WorkflowClient.newInstance(serviceStubs);
		System.out.println("Workflow started for Pick ID: " + pickInstruction.getPickId());
		// Create a WorkflowStub for the TravelWorkflow
		PickInstructionWorkflow workflowStub = workflowClient.
				newWorkflowStub(PickInstructionWorkflow.class,
				WorkflowOptions.newBuilder()
					.setTaskQueue("PICK_INSTRUCTION_QUEUE")
					.setWorkflowId("Order_workflow_" + pickInstruction.getPickId())
					.build()
		);
		
		try {
			WorkflowClient.start(workflowStub::startWorkflow, pickInstruction);
		} catch (WorkflowExecutionAlreadyStarted e) {
			System.out.println("Workflow already running for Pick ID: " + pickInstruction.getPickId() + ", skipping start");
		}
	}
}
