package com.fraudengine.config;

import com.fraudengine.dto.FraudDtos.FeedbackEvent;
import com.fraudengine.dto.FraudDtos.ScoredTransactionEvent;
import com.fraudengine.dto.FraudDtos.TransactionEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    /*
     * WHY A CUSTOM CONSUMER CONFIG?
     * Spring's auto-config for Kafka JSON deserialization needs
     * explicit type mapping to work reliably across topics.
     * Without this, the JsonDeserializer doesn't know which class
     * to deserialize into and throws ClassCastException at runtime.
     */

    private Map<String, Object> baseConsumerProps(String groupId) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.fraudengine.dto");
        return props;
    }

    // ── Factory for transactions.raw → FraudScorerService ────────────────────
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, TransactionEvent>
    kafkaListenerContainerFactory() {
        Map<String, Object> props = baseConsumerProps("fraud-scorer-group");
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, TransactionEvent.class.getName());

        ConsumerFactory<String, TransactionEvent> factory =
                new DefaultKafkaConsumerFactory<>(props,
                        new StringDeserializer(),
                        new JsonDeserializer<>(TransactionEvent.class, false));

        ConcurrentKafkaListenerContainerFactory<String, TransactionEvent> container =
                new ConcurrentKafkaListenerContainerFactory<>();
        container.setConsumerFactory(factory);
        container.setConcurrency(3); // 3 threads = matches 3 partitions
        return container;
    }

    // ── Factory for transactions.scored → DecisionEngineService ──────────────
    @Bean("scoredContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, ScoredTransactionEvent>
    scoredContainerFactory() {
        Map<String, Object> props = baseConsumerProps("decision-engine-group");

        ConsumerFactory<String, ScoredTransactionEvent> factory =
                new DefaultKafkaConsumerFactory<>(props,
                        new StringDeserializer(),
                        new JsonDeserializer<>(ScoredTransactionEvent.class, false));

        ConcurrentKafkaListenerContainerFactory<String, ScoredTransactionEvent> container =
                new ConcurrentKafkaListenerContainerFactory<>();
        container.setConsumerFactory(factory);
        return container;
    }

    // ── Factory for feedback.labels → FeedbackService ────────────────────────
    @Bean("feedbackContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, FeedbackEvent>
    feedbackContainerFactory() {
        Map<String, Object> props = baseConsumerProps("feedback-processor-group");

        ConsumerFactory<String, FeedbackEvent> factory =
                new DefaultKafkaConsumerFactory<>(props,
                        new StringDeserializer(),
                        new JsonDeserializer<>(FeedbackEvent.class, false));

        ConcurrentKafkaListenerContainerFactory<String, FeedbackEvent> container =
                new ConcurrentKafkaListenerContainerFactory<>();
        container.setConsumerFactory(factory);
        return container;
    }
}
