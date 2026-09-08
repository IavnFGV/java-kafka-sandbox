package io.drozda.sandbox.technicallog;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.apache.kafka.common.config.TopicConfig;

@Configuration(proxyBeanMethods = false)
public class TechnicalLogKafkaConfiguration {

    @Bean
    NewTopic platformTechnicalLogTopic(@Value("${app.kafka.topics.technical-logs}") String topic) {
        return TopicBuilder.name(topic)
                .partitions(1)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, "86400000")
                .build();
    }
}
