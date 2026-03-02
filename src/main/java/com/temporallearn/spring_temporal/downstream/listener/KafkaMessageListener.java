package com.temporallearn.spring_temporal.downstream.listener;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.temporallearn.spring_temporal.dto.PickInstruction;
import com.temporallearn.spring_temporal.starter.PickInstructionWorkflowStarter;

@Service
public class KafkaMessageListener {

	private final PickInstructionWorkflowStarter starter;
	
	public KafkaMessageListener(PickInstructionWorkflowStarter starter) {
		this.starter = starter;
	}
	
    @KafkaListener(topics = "my-topic", groupId = "my-consumer-group-id")
    public void listen(String message) {
        System.out.println("Received message: " + message);
        
        PickInstruction pi= new PickInstruction();
        pi.setPickId(message); // This becomes your Workflow ID
        pi.setItem("Screwdriver-Set-XL");
        pi.setTpid("TPID-5500");
        pi.setScannableBarcodes(java.util.List.of(
            "8833001122", 
            "8833001123", 
            "8833001124"
        ));
        pi.setPickLocation("ZONE-A-SHELF-42");
        pi.setDropLocation("PACKING-STATION-05");
        pi.setUom("BOX");
        pi.setQty(3);
        // PPS-related fields required by Butler Core
        pi.setPpsId(1);
        pi.setBinId("BIN-001");
        pi.setPpsPoint("PPS-POINT-01");
        pi.setSeatName("SEAT-01");
        pi.setSlotref("SLOT-REF-01");
        pi.setUserLoggedIn("operator1");
		starter.startWorkflow(pi);
        // Add your business logic here
    }
}