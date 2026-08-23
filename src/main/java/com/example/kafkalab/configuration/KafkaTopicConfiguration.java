package com.example.kafkalab.configuration;

import com.example.kafkalab.adapter.messaging.OrderEventTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Laboratuvarın ana topic'i ve DLT'si; uygulama açılışında
 * {@code KafkaAdmin} tarafından oluşturulur.
 *
 * <p>Retry topic'lerini {@code @RetryableTopic} kendisi oluşturur.
 */
@Configuration
public class KafkaTopicConfiguration {

    @Bean
    NewTopic orderEventsTopic() {

        return TopicBuilder.name(OrderEventTopics.MAIN)
                .partitions(OrderEventTopics.PARTITION_COUNT)
                .replicas(OrderEventTopics.REPLICA_COUNT)
                .build();
    }

    @Bean
    NewTopic orderEventsDltTopic() {

        return TopicBuilder.name(OrderEventTopics.DLT)
                .partitions(OrderEventTopics.PARTITION_COUNT)
                .replicas(OrderEventTopics.REPLICA_COUNT)
                .build();
    }
}
