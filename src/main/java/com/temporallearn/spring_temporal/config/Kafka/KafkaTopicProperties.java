package com.temporallearn.spring_temporal.config.Kafka;

import lombok.Data;
import lombok.EqualsAndHashCode;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * Configuration properties for Kafka topics read from Consul.
 * Maps kafka.topics.* configuration from Consul to Java properties.
 */
@Data
@Component
@ConfigurationProperties(prefix = "kafka.topics")
public class KafkaTopicProperties {

    // Defaults used when Consul is unavailable; overridden by kafka.topics.* from Consul
    private TransactionUpdates transactionUpdates = defaultTransactionUpdates();
    private ValidationResults validationResults = defaultValidationResults();
    private Orders orders = defaultOrders();

    private static TransactionUpdates defaultTransactionUpdates() {
        TransactionUpdates t = new TransactionUpdates();
        t.setName("transaction-updates-topic");
        return t;
    }

    private static ValidationResults defaultValidationResults() {
        ValidationResults v = new ValidationResults();
        v.setName("validation-results-topic");
        return v;
    }

    private static Orders defaultOrders() {
        Orders o = new Orders();
        o.setName("orders-topic");
        o.setPartitions(5);
        return o;
    }

    @Data
    public static class TopicConfig {
        private String name;
        private int partitions = 1;
        private int replicas = 1;
    }

    @EqualsAndHashCode(callSuper = false)
    public static class TransactionUpdates extends TopicConfig {
    }

    @EqualsAndHashCode(callSuper = false)
    public static class ValidationResults extends TopicConfig {
    }

    @EqualsAndHashCode(callSuper = false)
    public static class Orders extends TopicConfig {
    }
}
