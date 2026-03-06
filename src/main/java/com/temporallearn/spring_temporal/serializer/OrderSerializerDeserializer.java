package com.temporallearn.spring_temporal.serializer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.temporallearn.spring_temporal.dto.OrderDTO;

import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Kafka serializer for Order objects.
 * Converts Order objects to JSON bytes for publishing to Kafka topics.
 */
public class OrderSerializerDeserializer implements Serializer<OrderDTO>, Deserializer<OrderDTO> {

     private static final Logger logger = LoggerFactory.getLogger(OrderSerializerDeserializer.class);
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public OrderDTO deserialize(String topic, byte[] data) {
        if (data == null || data.length == 0) {
            logger.debug("Received null or empty bytes, returning null");
            return null;
        }

        try {
            String json = new String(data, StandardCharsets.UTF_8);
            OrderDTO orderDTO = objectMapper.readValue(json, OrderDTO.class);
            logger.debug("Deserialized OrderDTO: {} from topic: {}", orderDTO.getOrderId(), topic);
            return orderDTO;
        } catch (Exception e) {
            logger.error("Error deserializing OrderDTO from topic: {}", topic, e);
            throw new RuntimeException("Failed to deserialize OrderDTO", e);
        }
    }

    @Override
    public byte[] serialize(String topic, OrderDTO order) {
        if (order == null) {
            logger.debug("Order is null, returning null bytes");
            return null;
        }

        try {
            String json = objectMapper.writeValueAsString(order);
            logger.debug("Serialized Order: {} to JSON for topic: {}", order.getOrderId(), topic);
            return json.getBytes(StandardCharsets.UTF_8);
        } catch (Exception e) {
            logger.error("Error serializing Order: {}", order.getOrderId(), e);
            throw new RuntimeException("Failed to serialize Order", e);
        }
    }

    @Override
    public void close() {
        // No resources to close
    }

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        // no configuration needed for this simple serializer/deserializer
        // method left intentionally blank to satisfy interface contract
    }
}
