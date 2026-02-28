package com.temporallearn.spring_temporal.grpc;

import com.greyorange.butler.core.grpc.ButlerCoreServiceGrpc;
import com.greyorange.butler.core.grpc.CarrierInfo;
import com.greyorange.butler.core.grpc.ExceptionData;
import com.greyorange.butler.core.grpc.GetPickInstructionStatusRequest;
import com.greyorange.butler.core.grpc.GetPickInstructionStatusResponse;
import com.greyorange.butler.core.grpc.NodePickDetails;
import com.greyorange.butler.core.grpc.NodePickDetailsInfo;
import com.greyorange.butler.core.grpc.PickedItemInfo;
import com.greyorange.butler.core.grpc.PpsBinId;
import com.greyorange.butler.core.grpc.UpdatePickInstructionRequest;
import com.greyorange.butler.core.grpc.UpdatePickInstructionResponse;
import com.temporallearn.spring_temporal.dto.UpdatePickInstructionDto;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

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
     * Update pick instruction with full transaction details in Butler Core.
     *
     * @param dto the UpdatePickInstructionDto containing all pick update fields
     * @return UpdatePickInstructionResponse containing status and message
     */
    public UpdatePickInstructionResponse updatePickInstruction(UpdatePickInstructionDto dto) {
        log.info("Calling Butler Core to update pick instruction - orderId: {}, transactionId: {}, ppsId: {}",
                dto.getOrderId(), dto.getTransactionId(), dto.getPpsId());

        // Return mock response if mock mode is enabled
        if (mockEnabled) {
            log.info("MOCK MODE: Returning simulated response for pick instruction update");
            UpdatePickInstructionResponse mockResponse = UpdatePickInstructionResponse.newBuilder()
                    .setStatus("SUCCESS")
                    .setMessage("Mock response - pick instruction updated successfully")
                    .build();
            log.info("MOCK response - status: {}, message: {}",
                    mockResponse.getStatus(), mockResponse.getMessage());
            return mockResponse;
        }

        UpdatePickInstructionRequest request = buildUpdateRequest(dto);

        try {
            UpdatePickInstructionResponse response = blockingStub
                    .withDeadlineAfter(timeoutSeconds, TimeUnit.SECONDS)
                    .updatePickInstruction(request);

            log.info("Butler Core response - status: {}, message: {}",
                    response.getStatus(), response.getMessage());

            return response;

        } catch (StatusRuntimeException e) {
            log.error("gRPC call to Butler Core failed - status: {}, description: {}",
                    e.getStatus().getCode(), e.getStatus().getDescription(), e);
            throw new RuntimeException("Failed to update pick instruction in Butler Core: " + e.getMessage(), e);
        }
    }

    /**
     * Get pick instruction status from Butler Core.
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

    // ---- Private helper methods to build proto messages from DTOs ----

    private UpdatePickInstructionRequest buildUpdateRequest(UpdatePickInstructionDto dto) {
        UpdatePickInstructionRequest.Builder builder = UpdatePickInstructionRequest.newBuilder();

        if (dto.getPickedItemInfoList() != null) {
            builder.addAllPickedItemInfoList(
                dto.getPickedItemInfoList().stream()
                    .map(this::toPickedItemInfo)
                    .collect(Collectors.toList())
            );
        }
        if (dto.getSlotref() != null) builder.setSlotref(dto.getSlotref());
        if (dto.getOrderId() != null) builder.setOrderId(dto.getOrderId());
        if (dto.getNodePickedDetails() != null) {
            builder.addAllNodePickedDetails(
                dto.getNodePickedDetails().stream()
                    .map(this::toNodePickDetails)
                    .collect(Collectors.toList())
            );
        }
        if (dto.getPpsbinId() != null) {
            builder.setPpsbinId(PpsBinId.newBuilder()
                    .setPpsId(dto.getPpsbinId().getPpsId())
                    .setBinId(dto.getPpsbinId().getBinId() != null ? dto.getPpsbinId().getBinId() : "")
                    .build());
        }
        builder.setPpsId(dto.getPpsId());
        if (dto.getPpsbinList() != null) builder.addAllPpsbinList(dto.getPpsbinList());
        if (dto.getPpsPoint() != null) builder.setPpsPoint(dto.getPpsPoint());
        builder.setIsMarkedContainerScanned(dto.isMarkedContainerScanned());
        if (dto.getSeatName() != null) builder.setSeatName(dto.getSeatName());
        if (dto.getTransactionId() != null) builder.setTransactionId(dto.getTransactionId());
        if (dto.getChecklists() != null) builder.addAllChecklists(dto.getChecklists());
        if (dto.getCarrierInfo() != null) {
            UpdatePickInstructionDto.CarrierInfoDto ci = dto.getCarrierInfo();
            builder.setCarrierInfo(CarrierInfo.newBuilder()
                    .setType(ci.getType() != null ? ci.getType() : "")
                    .setCarrierType(ci.getCarrierType() != null ? ci.getCarrierType() : "")
                    .setBarcode(ci.getBarcode() != null ? ci.getBarcode() : "")
                    .build());
        }
        if (dto.getIrtBinSerial() != null) builder.setIrtBinSerial(dto.getIrtBinSerial());
        if (dto.getUserLoggedIn() != null) builder.setUserLoggedIn(dto.getUserLoggedIn());
        if (dto.getDestBarcode() != null) builder.setDestBarcode(dto.getDestBarcode());
        if (dto.getDestRollcageBarcode() != null) builder.setDestRollcageBarcode(dto.getDestRollcageBarcode());
        if (dto.getBarcodeDataScanned() != null) builder.setBarcodeDataScanned(dto.getBarcodeDataScanned());
        if (dto.getDanglingArea() != null) builder.setDanglingArea(dto.getDanglingArea());

        return builder.build();
    }

    private PickedItemInfo toPickedItemInfo(UpdatePickInstructionDto.PickedItemInfoDto dto) {
        PickedItemInfo.Builder builder = PickedItemInfo.newBuilder()
                .setTpid(dto.getTpid())
                .setUom(dto.getUom() != null ? dto.getUom() : "")
                .setItemUid(dto.getItemUid() != null ? dto.getItemUid() : "")
                .setPickedQty(dto.getPickedQty());

        if (dto.getPickInstructionIds() != null) {
            builder.addAllPickInstructionIds(dto.getPickInstructionIds());
        }

        if (dto.getException() != null) {
            UpdatePickInstructionDto.ExceptionDataDto ex = dto.getException();
            builder.setException(ExceptionData.newBuilder()
                    .setMissing(ex.getMissing())
                    .setUnscannable(ex.getUnscannable())
                    .setPhysicallyDamaged(ex.getPhysicallyDamaged())
                    .setChecklistException(ex.getChecklistException())
                    .build());
        }

        return builder.build();
    }

    private NodePickDetails toNodePickDetails(UpdatePickInstructionDto.NodePickDetailsDto dto) {
        NodePickDetails.Builder builder = NodePickDetails.newBuilder()
                .setId(dto.getId() != null ? dto.getId() : "")
                .setType(dto.getType() != null ? dto.getType() : "");

        if (dto.getChildren() != null) {
            builder.addAllChildren(
                dto.getChildren().stream()
                    .map(this::toNodePickDetails)
                    .collect(Collectors.toList())
            );
        }

        if (dto.getDetails() != null) {
            UpdatePickInstructionDto.NodePickDetailsInfoDto info = dto.getDetails();
            NodePickDetailsInfo.Builder infoBuilder = NodePickDetailsInfo.newBuilder()
                    .setQuantity(info.getQuantity())
                    .setTransactionType(info.getTransactionType() != null ? info.getTransactionType() : "");
            if (info.getBarcodeReferences() != null) {
                infoBuilder.addAllBarcodeReferences(info.getBarcodeReferences());
            }
            builder.setDetails(infoBuilder.build());
        }

        return builder.build();
    }
}
