package io.drozda.sandbox.lab;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.StringSerializer;

/** A real KafkaProducer that is rebuilt when the learner changes its configuration. */
final class LabProducer {

    final LabDefinition.ProducerDef def;
    final NetworkLink link;
    private final LabSession session;
    private final Map<String, Object> config;
    private KafkaProducer<String, String> client;

    LabProducer(LabSession session, LabDefinition.ProducerDef def) {
        this.session = session;
        this.def = def;
        this.config = new HashMap<>(def.config());
        this.link = session.newLink(def.id());
    }

    synchronized KafkaProducer<String, String> client() {
        if (client == null) {
            Map<String, Object> settings = session.producerConfig(def.id(), config, link);
            settings.computeIfPresent("transactional.id", (name, value) -> session.scoped(String.valueOf(value)));
            client = new KafkaProducer<>(settings, new StringSerializer(), new StringSerializer());
            if (settings.containsKey("transactional.id")) client.initTransactions();
        }
        return client;
    }

    synchronized void reconfigure(Map<String, Object> changes) {
        config.putAll(changes);
        closeClient();
    }

    synchronized Map<String, Object> settings() {
        return Map.copyOf(config);
    }

    synchronized double metric(String name) {
        if (client == null) return 0;
        return client.metrics().entrySet().stream()
                .filter(entry -> entry.getKey().name().equals(name) && entry.getKey().group().equals("producer-metrics"))
                .mapToDouble(entry -> ((Number) entry.getValue().metricValue()).doubleValue())
                .filter(Double::isFinite).findFirst().orElse(0);
    }

    synchronized void closeClient() {
        if (client != null) client.close(Duration.ofSeconds(1));
        client = null;
    }

    void dispose() {
        link.down(true);
        closeClient();
        link.close();
    }
}
