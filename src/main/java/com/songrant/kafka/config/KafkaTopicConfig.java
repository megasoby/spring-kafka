package com.songrant.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Value("${kafka.topics.message-topic}")
    private String messageTopic;

    @Value("${kafka.topics.notification-topic}")
    private String notificationTopic;

    @Bean
    public NewTopic messageTopic() {
        return TopicBuilder
                .name(messageTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic notificationTopic() {
        return TopicBuilder
                .name(notificationTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

}

