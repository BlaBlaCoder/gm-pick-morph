package com.temporallearn.spring_temporal.grpc;

import com.temporallearn.spring_temporal.grpc.butlercore.ButlerCoreServiceGrpc;
import com.temporallearn.spring_temporal.grpc.butlercore.UpdatePickInstructionRequest;
import com.temporallearn.spring_temporal.grpc.butlercore.UpdatePickInstructionResponse;
import com.temporallearn.spring_temporal.grpc.butlercore.GetPickInstructionStatusRequest;
import com.temporallearn.spring_temporal.grpc.butlercore.GetPickInstructionStatusResponse;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
@Slf4j
public class ButlerCoreGrpcClient {

    @Value("${butler.core.grpc.host:localhost}")
    private String host;

    @Value("${butler.core.grpc.port:9090}")
    private int port;

    @Value("${butler.core.grpc.timeout-seconds:30}")
    private int timeoutSeconds;

    @Value("${butler.core.grpc.mock-enabled:true}")
    private boolean mockEnabled;

    private ManagedChannel channel;
    private ButlerCoreServiceGrpc.ButlerCoreServiceBlockingStub blockingStub;

    @PostConstruct
    public void init() {
        log.info("Initializing Butler Core gRPC client - host: {}, port: {}, mockEnabled: {}", host, port, mockEnabled);
        
        if (!mockEnabled) {
            channel = ManagedChannelBuilder.forAddress(host, port)
                    .usePlaintext() // Use TLS in production
                    .keepAliveTime(30, TimeUnit.SECONDS)
                    .keepAliveTimeout(10, TimeUnit.SECONDS)
                    .build();
            
            blockingStub = ButlerCoreServiceGrpc.newBlockingStub(channel);
            log.info("Butler Core gRPC client initialized successfully");
        } else {
            log.warn("Butler Core gRPC client running in MOCK mode - will return simulated responses");
        }
    }

    @PreDestroy
    public void shutdown() {
        log.info("Shutting down Butler Core gRPC client");
        if (channel != null && !channel.isShutdown()) {
            try {
                channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                log.warn("Interrupted while shutting down gRPC channel", e);
                channel.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Update pick instruction with transaction details in Butler Core
     *
     * @param pickId        the pick instruction ID
     * @param transactionId the transaction ID
     * @param status        the current status
     * @param processedQty  the quantity processed in this transaction
     * @param item          the item being picked
     * @param uom           unit of measure
     * @return UpdatePickInstructionResponse containing completion status
     */
    public UpdatePickInstructionResponse updatePickInstruction(
            String pickId, 
            String transactionId, 
            String status,
            int processedQty,
            String item,
            String uom) {
        
        log.info("Calling Butler Core to update pick instruction - pickId: {}, transactionId: {}, status: {}", 
                pickId, transactionId, status);

        // Return mock response if mock mode is enabled
        if (mockEnabled) {
            log.info("MOCK MODE: Returning simulated response for pick instruction update");
            UpdatePickInstructionResponse mockResponse = UpdatePickInstructionResponse.newBuilder()
                    .setSuccess(true)
                    .setIsComplete(processedQty >= 10) // Simulate completion when qty >= 10
                    .setMessage("Mock response - pick instruction updated successfully")
                    .setTotalQty(10)
                    .setProcessedQty(processedQty)
                    .setRemainingQty(Math.max(0, 10 - processedQty))
                    .build();
            log.info("MOCK response - success: {}, isComplete: {}, totalQty: {}, processedQty: {}, remainingQty: {}", 
                    mockResponse.getSuccess(), 
                    mockResponse.getIsComplete(),
                    mockResponse.getTotalQty(),
                    mockResponse.getProcessedQty(),
                    mockResponse.getRemainingQty());
            return mockResponse;
        }

        UpdatePickInstructionRequest request = UpdatePickInstructionRequest.newBuilder()
                .setPickId(pickId)
                .setTransactionId(transactionId)
                .setStatus(status != null ? status : "")
                .setProcessedQty(processedQty)
                .setItem(item != null ? item : "")
                .setUom(uom != null ? uom : "")
                .build();

        try {
            UpdatePickInstructionResponse response = blockingStub
                    .withDeadlineAfter(timeoutSeconds, TimeUnit.SECONDS)
                    .updatePickInstruction(request);

            log.info("Butler Core response - success: {}, isComplete: {}, message: {}, totalQty: {}, processedQty: {}, remainingQty: {}", 
                    response.getSuccess(), 
                    response.getIsComplete(), 
                    response.getMessage(),
                    response.getTotalQty(),
                    response.getProcessedQty(),
                    response.getRemainingQty());

            return response;

        } catch (StatusRuntimeException e) {
            log.error("gRPC call to Butler Core failed - status: {}, description: {}", 
                    e.getStatus().getCode(), e.getStatus().getDescription(), e);
            throw new RuntimeException("Failed to update pick instruction in Butler Core: " + e.getMessage(), e);
        }
    }

    /**
     * Get pick instruction status from Butler Core
     *
     * @param pickId the pick instruction ID
     * @return GetPickInstructionStatusResponse with current status
     */
    public GetPickInstructionStatusResponse getPickInstructionStatus(String pickId) {
        log.info("Getting pick instruction status from Butler Core - pickId: {}", pickId);

        // Return mock response if mock mode is enabled
        if (mockEnabled) {
            log.info("MOCK MODE: Returning simulated status for pick instruction");
            return GetPickInstructionStatusResponse.newBuilder()
                    .setPickId(pickId)
                    .setStatus("IN_PROGRESS")
                    .setIsComplete(false)
                    .setTotalQty(10)
                    .setProcessedQty(0)
                    .setRemainingQty(10)
                    .build();
        }

        GetPickInstructionStatusRequest request = GetPickInstructionStatusRequest.newBuilder()
                .setPickId(pickId)
                .build();

        try {
            GetPickInstructionStatusResponse response = blockingStub
                    .withDeadlineAfter(timeoutSeconds, TimeUnit.SECONDS)
                    .getPickInstructionStatus(request);

            log.info("Butler Core status response - pickId: {}, status: {}, isComplete: {}", 
                    response.getPickId(), response.getStatus(), response.getIsComplete());

            return response;

        } catch (StatusRuntimeException e) {
            log.error("gRPC call to get pick instruction status failed - status: {}, description: {}", 
                    e.getStatus().getCode(), e.getStatus().getDescription(), e);
            throw new RuntimeException("Failed to get pick instruction status from Butler Core: " + e.getMessage(), e);
        }
    }
}
