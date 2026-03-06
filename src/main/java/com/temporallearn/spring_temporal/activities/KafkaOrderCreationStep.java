package com.temporallearn.spring_temporal.activities;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.temporallearn.spring_temporal.dto.OrderDTO;
import com.temporallearn.spring_temporal.dto.PickInstruction;
import com.temporallearn.spring_temporal.entity.OrderEntity;
import com.temporallearn.spring_temporal.entity.OrderLineEntity;
import com.temporallearn.spring_temporal.entity.OrderStatusEnum;
import com.temporallearn.spring_temporal.entity.OrderSubStatusEnum;
import com.temporallearn.spring_temporal.entity.PickInstructionEntity;
import com.temporallearn.spring_temporal.repository.OrderLineRepository;
import com.temporallearn.spring_temporal.repository.OrderRepository;
import com.temporallearn.spring_temporal.repository.PickInstructionRepository;

@Component
public class KafkaOrderCreationStep implements IFlowStep {
    @Value("${kafka.topics.orders.name:orders-topic}")
    private String ordersTopic;
    
    @Autowired
    private OrderLineRepository orderLineRepository;

    @Autowired
    private PickInstructionRepository pickInstructionRepository;

    @Autowired
    private OrderRepository orderRepository;
    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Override
    public IContext Validate(IContext context) {
        // Implement validation logic here
        if(context.getInstruction()!= null && context.getInstruction().getPickId() != null) {
               } else {
            throw new IllegalArgumentException("Invalid PickInstruction: missing pickId");
            }
        return context;
    }

    @Override
    public IContext process(IContext context) {
        PickInstruction pi = context.getInstruction();
        // if (!orderRepository.existsByOrderId(pi.getPickId())) {
        //     OrderEntity orderEntity = new OrderEntity();
        //     orderEntity.setOrderId(pi.getPickId());
        //     orderEntity.setMetadata(new HashMap<>());
        //     orderEntity.setStatus(OrderStatusEnum.CREATED);
        //     orderEntity.setSubStatus(OrderSubStatusEnum.PENDING);
        //     orderEntity.setCreatedAt(Instant.now());
        //     orderRepository.save(orderEntity);
        //     // log.info("Persisted OrderEntity for orderId: {}", pi.getPickId());
        // }

        // if (!orderLineRepository.existsByPickInstructionId(pi.getPickId())) {
        //     OrderLineEntity lineEntity = new OrderLineEntity();
        //     lineEntity.setOrderId(pi.getPickId());
        //     lineEntity.setPickInstructionId(pi.getPickId());
        //     lineEntity.setItem(pi.getItem());
        //     lineEntity.setTpid(pi.getTpid());
        //     lineEntity.setUom(pi.getUom());
        //     lineEntity.setQty(pi.getQty());
        //     lineEntity.setScannableBarcodes(
        //             pi.getScannableBarcodes() != null ? pi.getScannableBarcodes() : Collections.emptyList());
        //     lineEntity.setPickLocation(pi.getPickLocation());
        //     lineEntity.setDropLocation(pi.getDropLocation());
        //     lineEntity.setCreatedAt(Instant.now());
        //     orderLineRepository.save(lineEntity);
        //     // log.info("Persisted OrderLineEntity for pickInstructionId: {}", pi.getPickId());
        // }

        // if (!pickInstructionRepository.existsByPickId(pi.getPickId())) {
        //     PickInstructionEntity piEntity = new PickInstructionEntity();
        //     piEntity.setPickId(pi.getPickId());
        //     piEntity.setItem(pi.getItem());
        //     piEntity.setTpid(pi.getTpid());
        //     piEntity.setUom(pi.getUom());
        //     piEntity.setQty(pi.getQty());
        //     piEntity.setScannableBarcodes(
        //             pi.getScannableBarcodes() != null ? pi.getScannableBarcodes() : Collections.emptyList());
        //     piEntity.setPickLocation(pi.getPickLocation());
        //     piEntity.setDropLocation(pi.getDropLocation());
        //     piEntity.setPpsId(pi.getPpsId());
        //     piEntity.setBinId(pi.getBinId());
        //     piEntity.setPpsPoint(pi.getPpsPoint());
        //     piEntity.setSeatName(pi.getSeatName());
        //     piEntity.setSlotref(pi.getSlotref());
        //     piEntity.setUserLoggedIn(pi.getUserLoggedIn());
        //     piEntity.setMarkedContainerScanned(pi.isMarkedContainerScanned());
        //     piEntity.setCreatedAt(Instant.now());
        //     pickInstructionRepository.save(piEntity);
        //     // log.info("Persisted PickInstructionEntity for pickId: {}", pi.getPickId());
        // }

        // Build model objects to construct the OrderDTO
        com.temporallearn.spring_temporal.models.Order orderModel =
                new com.temporallearn.spring_temporal.models.Order();
        orderModel.setOrderId(pi.getPickId());
        orderModel.setMetadata(new HashMap<>());
        orderModel.setOrderLines(Collections.emptyList());

        com.temporallearn.spring_temporal.models.OrderLine orderLineModel =
                new com.temporallearn.spring_temporal.models.OrderLine();
        orderLineModel.setPickInstructionId(pi.getPickId());
        orderLineModel.setItem(pi.getItem());
        orderLineModel.setTpid(pi.getTpid());
        orderLineModel.setUom(pi.getUom());
        orderLineModel.setQty(pi.getQty());
        orderLineModel.setScannableBarcodes(
                pi.getScannableBarcodes() != null ? pi.getScannableBarcodes() : Collections.emptyList());
        orderLineModel.setPickLocation(pi.getPickLocation());
        orderLineModel.setDropLocation(pi.getDropLocation());

        com.temporallearn.spring_temporal.models.PickInstruction piModel =
                new com.temporallearn.spring_temporal.models.PickInstruction();
        piModel.setPickId(pi.getPickId());
        piModel.setItem(pi.getItem());
        piModel.setTpid(pi.getTpid());
        piModel.setUom(pi.getUom());
        piModel.setQty(pi.getQty());
        piModel.setScannableBarcodes(
                pi.getScannableBarcodes() != null ? pi.getScannableBarcodes() : Collections.emptyList());
        piModel.setPickLocation(pi.getPickLocation());
        piModel.setDropLocation(pi.getDropLocation());
        piModel.setPpsId(pi.getPpsId());
        piModel.setBinId(pi.getBinId());
        piModel.setPpsPoint(pi.getPpsPoint());
        piModel.setSeatName(pi.getSeatName());
        piModel.setSlotref(pi.getSlotref());
        piModel.setUserLoggedIn(pi.getUserLoggedIn());
        piModel.setMarkedContainerScanned(pi.isMarkedContainerScanned());

        // Publish OrderDTO to downstream Kafka topic
        OrderDTO orderDTO = OrderDTO.fromModels(orderModel, orderLineModel, piModel);
        kafkaTemplate.send(ordersTopic, orderDTO.getOrderId(), orderDTO);
        return context;
    }

    @Override
    public IContext postprocess(IContext context) {
        // Implement post-processing logic here
        return context;
    }

}
