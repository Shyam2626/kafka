package com.practice.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Spring's KafkaAdmin creates this topic at startup if it doesn't exist.
 * If you already created it with kafka-topics in step 2, nothing happens.
 */
@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic ticketEventsTopic(@Value("${app.kafka.topic}") String topic) {
        return TopicBuilder.name(topic)
                .partitions(6)
                .replicas(3)
                .config("min.insync.replicas", "2")
                .build();
    }
}
