package com.temporallearn.spring_temporal.config.Kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares Kafka topics as Spring beans.
 * Topics are auto-created on application startup if they don't already exist.
 * Topic configuration is read from Consul.
 */
@Configuration
public class KafkaTopicConfig {

    @Autowired
    private KafkaTopicProperties kafkaTopicProperties;

    @Bean
    public NewTopic transactionUpdatesTopic() {
        KafkaTopicProperties.TransactionUpdates config = kafkaTopicProperties.getTransactionUpdates();
        return TopicBuilder.name(config.getName())
                .partitions(config.getPartitions())
                .replicas(config.getReplicas())
                .build();
    }

    @Bean
    public NewTopic validationResultsTopic() {
        KafkaTopicProperties.ValidationResults config = kafkaTopicProperties.getValidationResults();
        return TopicBuilder.name(config.getName())
                .partitions(config.getPartitions())
                .replicas(config.getReplicas())
                .build();
    }

    // 5 partitions = 1 per replica (matches MAX_REPLICAS in autoscale.sh)
    // Each scaled replica gets its own partition → no duplicate processing
    @Bean
    public NewTopic myTopic() {
        return TopicBuilder.name("my-topic")
                .partitions(5)
                .replicas(1)
                .build();
    }
}
