package com.fraudengine.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    /*
     * WHY PARTITIONS MATTER:
     * Partitioning by userId means all events for the same user
     * go to the same partition → same consumer → correct ordering
     * per user. This is critical for velocity checks (you need
     * all of a user's transactions in sequence).
     *
     * 3 partitions = 3 consumers can process in parallel.
     */

    @Value("${app.kafka.topic.transactions-raw}")
    private String rawTopic;

    @Value("${app.kafka.topic.transactions-scored}")
    private String scoredTopic;

    @Value("${app.kafka.topic.fraud-decisions}")
    private String decisionsTopic;

    @Value("${app.kafka.topic.feedback}")
    private String feedbackTopic;

    @Bean
    public NewTopic transactionsRawTopic() {
        return TopicBuilder.name(rawTopic)
                .partitions(3)
                .replicas(1)    // 1 replica is fine for local dev
                .build();
    }

    @Bean
    public NewTopic transactionsScoredTopic() {
        return TopicBuilder.name(scoredTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic fraudDecisionsTopic() {
        return TopicBuilder.name(decisionsTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic feedbackTopic() {
        return TopicBuilder.name(feedbackTopic)
                .partitions(1)  // feedback volume is low, 1 partition is fine
                .replicas(1)
                .build();
    }
}
