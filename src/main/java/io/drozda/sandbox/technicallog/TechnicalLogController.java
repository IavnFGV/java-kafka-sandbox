package io.drozda.sandbox.technicallog;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.beans.factory.DisposableBean;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

@RestController
public class TechnicalLogController implements DisposableBean {

    private final ObjectMapper objectMapper;
    private final String topic;
    private final KafkaConsumer<String, String> consumer;

    public TechnicalLogController(
            KafkaProperties kafkaProperties,
            ObjectMapper objectMapper,
            @Value("${app.kafka.topics.technical-logs}") String topic
    ) {
        this.objectMapper = objectMapper;
        this.topic = topic;
        Map<String, Object> properties = new HashMap<>(kafkaProperties.buildConsumerProperties());
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "technical-log-browser-" + java.util.UUID.randomUUID());
        properties.put(ConsumerConfig.CLIENT_ID_CONFIG, "technical-log-browser");
        consumer = new KafkaConsumer<>(properties);
        consumer.assign(java.util.List.of(new TopicPartition(topic, 0)));
    }

    @GetMapping("/api/technical-logs")
    public synchronized TechnicalLogResponse logs(
            @RequestParam(defaultValue = "-1") long after,
            @RequestParam(required = false) String scenarioId,
            @RequestParam(required = false) String runId
    ) {
        TopicPartition partition = new TopicPartition(topic, 0);
        var events = new ArrayList<JsonNode>();
        long nextOffset = after;
        try {
            if (after < 0) {
                consumer.seekToBeginning(java.util.List.of(partition));
            } else {
                consumer.seek(partition, after + 1);
            }
            for (var record : consumer.poll(Duration.ofMillis(800))) {
                nextOffset = Math.max(nextOffset, record.offset());
                JsonNode event = objectMapper.readTree(record.value());
                boolean scenarioMatches = scenarioId == null || scenarioId.isBlank()
                        || scenarioId.equals(event.path("scenarioId").asText());
                boolean runMatches = runId == null || runId.isBlank()
                        || runId.equals(event.path("runId").asText());
                if (scenarioMatches && runMatches) events.add(event);
            }
        } catch (Exception exception) {
            throw new IllegalStateException("Cannot read technical logs from Kafka", exception);
        }
        return new TechnicalLogResponse(nextOffset, events);
    }

    @Override
    public void destroy() {
        consumer.close(Duration.ofSeconds(2));
    }
}
