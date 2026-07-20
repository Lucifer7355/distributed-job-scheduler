package com.djs.store;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;

/**
 * Publishes job lifecycle events to Kafka for observability / downstream systems.
 */
@Component
public class KafkaJobEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaJobEventPublisher.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String topic;
    private final boolean enabled;

    public KafkaJobEventPublisher(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            @Value("${djs.kafka.topic:djs.job.events}") String topic,
            @Value("${djs.kafka.enabled:true}") boolean enabled
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.topic = topic;
        this.enabled = enabled;
    }

    public void publish(String eventType, String jobInstanceId, Map<String, Object> details) {
        if (!enabled) {
            return;
        }
        try {
            String payload = objectMapper.writeValueAsString(Map.of(
                    "eventType", eventType,
                    "jobInstanceId", jobInstanceId,
                    "timestamp", Instant.now().toString(),
                    "details", details == null ? Map.of() : details
            ));
            kafkaTemplate.send(topic, jobInstanceId, payload);
        } catch (JsonProcessingException e) {
            log.warn("Failed to serialize Kafka event for {}: {}", jobInstanceId, e.getMessage());
        } catch (Exception e) {
            log.warn("Failed to publish Kafka event for {}: {}", jobInstanceId, e.getMessage());
        }
    }
}
