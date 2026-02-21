package com.temporallearn.spring_temporal.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.temporallearn.spring_temporal.dto.PickInstruction;
import com.temporallearn.spring_temporal.dto.TransactionUpdate;
import com.temporallearn.spring_temporal.dto.ValidationResult;
import com.temporallearn.spring_temporal.starter.PickInstructionWorkflowStarter;
import com.temporallearn.spring_temporal.workflow.PickInstructionWorkflow;

import io.temporal.client.WorkflowClient;
import io.temporal.serviceclient.WorkflowServiceStubs;

@RestController
@RequestMapping("/Order")
public class PickWorkflowController {
	
	private final PickInstructionWorkflowStarter starter;
	
	@Autowired
	private WorkflowServiceStubs serviceStubs;
	
	public PickWorkflowController(PickInstructionWorkflowStarter starter) {
		this.starter = starter;
	}
	
	@PostMapping("/pick_instruction")
	public ResponseEntity<String> bookTravel(@RequestBody PickInstruction pickInstruction) {
		starter.startWorkflow(pickInstruction);
		return ResponseEntity.ok("Travel booking workflow started for user: " + 
				pickInstruction.getPickId());
	}

	/**
	 * Test endpoint to send validation result signal to a running workflow.
	 * Example: POST /Order/validate
	 * Body: {"orderId": "PI-998877", "transactionId": "TXN-123", "success": true}
	 */
	@PostMapping("/validate")
	public ResponseEntity<String> sendValidationResult(@RequestBody ValidationResult result) {
		WorkflowClient workflowClient = WorkflowClient.newInstance(serviceStubs);
		
		String workflowId = "Order_workflow_" + result.getOrderId();
		
		PickInstructionWorkflow workflow = workflowClient.newWorkflowStub(
			PickInstructionWorkflow.class,
			workflowId
		);
		
		workflow.onValidationResult(result);
		return ResponseEntity.ok("Validation signal sent to workflow: " + workflowId);
	}

	/**
	 * Terminate a stuck/running workflow.
	 * Example: DELETE /Order/terminate/PI-998877
	 */
	@DeleteMapping("/terminate/{pickId}")
	public ResponseEntity<String> terminateWorkflow(@PathVariable String pickId) {
		WorkflowClient workflowClient = WorkflowClient.newInstance(serviceStubs);
		String workflowId = "Order_workflow_" + pickId;
		workflowClient.newUntypedWorkflowStub(workflowId).terminate("Manually terminated");
		return ResponseEntity.ok("Workflow terminated: " + workflowId);
	}

	/**
	 * Send transaction update signal to a running workflow.
	 * Commands: UPDATE, CANCEL, COMPLETE, RETRY
	 * Status: IN_PROGRESS, COMPLETED, FAILED
	 */
	@PostMapping("/transaction-update")
	public ResponseEntity<String> sendTransactionUpdate(@RequestBody TransactionUpdate update) {
		WorkflowClient workflowClient = WorkflowClient.newInstance(serviceStubs);
		
		String workflowId = "Order_workflow_" + update.getPickId();
		
		PickInstructionWorkflow workflow = workflowClient.newWorkflowStub(
			PickInstructionWorkflow.class,
			workflowId
		);
		
		workflow.onTransactionUpdate(update);
		return ResponseEntity.ok("Transaction update sent to workflow: " + workflowId 
			+ ", command: " + update.getCommand() + ", status: " + update.getStatus());
	}
}
