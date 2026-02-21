package com.temporallearn.spring_temporal.upstream.listener;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.temporallearn.spring_temporal.dto.PickInstruction;
import com.temporallearn.spring_temporal.starter.PickInstructionWorkflowStarter;

// Disabled - KafkaMessageListener in downstream/listener handles my-topic
// @Service
public class KafkaMessageListener1 {

	private final PickInstructionWorkflowStarter starter;
	
	public KafkaMessageListener1(PickInstructionWorkflowStarter starter) {
		this.starter = starter;
	}
	
    // @KafkaListener(topics = "my-topic", groupId = "my-consumer-group-id")
    public void listen(String message) {
        System.out.println("Received message: " + message);
        
        PickInstruction request= new PickInstruction();
		starter.startWorkflow(request);
        // Add your business logic here
    }
}