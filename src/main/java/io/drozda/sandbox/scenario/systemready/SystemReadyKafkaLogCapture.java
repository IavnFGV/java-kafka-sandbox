package io.drozda.sandbox.scenario.systemready;

import java.util.ArrayList;
import java.util.List;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.HashSet;
import java.util.Set;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.support.serializer.JsonSerializer;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.drozda.sandbox.technicallog.TechnicalLogEvent;

public class SystemReadyKafkaLogCapture extends AppenderBase<ILoggingEvent> implements DisposableBean {

    public static final String CLIENT_ID = "system-ready-listener";
    public static final int CONNECTION_ATTEMPT_LIMIT = 10;
    private static final int MAX_EVENTS = 500;
    private final List<String> events = new ArrayList<>();
    private final List<Logger> kafkaLoggers;
    private final BlockingQueue<TechnicalLogEvent> publishQueue = new ArrayBlockingQueue<>(256);
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final KafkaProducer<String, TechnicalLogEvent> producer;
    private final String topic;
    private final String runId;
    private final Thread publisherThread;
    private final Set<String> explainedKinds = new HashSet<>();
    private final AtomicInteger connectionFailures = new AtomicInteger();

    public SystemReadyKafkaLogCapture(
            @Value("${platform.kafka.bootstrap-servers:host.docker.internal:9092}") String platformBootstrapServers,
            @Value("${app.kafka.topics.technical-logs:platform-technical-logs}") String topic,
            @Value("${scenario.system-ready.run-id:standalone-run}") String runId
    ) {
        this.topic = topic;
        this.runId = runId;
        this.producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, platformBootstrapServers,
                ProducerConfig.CLIENT_ID_CONFIG, "platform-technical-log-producer",
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class,
                ProducerConfig.ACKS_CONFIG, "1"
        ));
        kafkaLoggers = List.of(
                logger("org.apache.kafka.clients.NetworkClient"),
                logger("org.apache.kafka.clients.Metadata"),
                logger("org.apache.kafka.clients.consumer.internals.ConsumerCoordinator"),
                logger("org.apache.kafka.clients.consumer.internals.ClassicKafkaConsumer"),
                logger("org.springframework.kafka.listener.KafkaMessageListenerContainer")
        );
        setContext(kafkaLoggers.get(0).getLoggerContext());
        setName("system-ready-kafka-log-capture");
        start();
        kafkaLoggers.forEach(logger -> logger.addAppender(this));
        publisherThread = new Thread(this::publishLoop, "system-ready-log-publisher");
        publisherThread.setDaemon(true);
        publisherThread.start();
    }

    @Override
    protected synchronized void append(ILoggingEvent event) {
        String message = event.getFormattedMessage();
        if (message.contains(CLIENT_ID) && message.contains("could not be established")) {
            connectionFailures.incrementAndGet();
        }
        if (message.contains(CLIENT_ID) && events.size() < MAX_EVENTS) {
            events.add(event.getLevel() + " " + message);
            publishQueue.offer(toTechnicalEvent(event, message));
        }
    }

    public synchronized List<String> events() {
        return List.copyOf(events);
    }

    public int connectionFailureCount() {
        return connectionFailures.get();
    }

    public synchronized void recordInjectedBean(String beanType, String injectedInto) {
        String message = "Spring created " + beanType + " and injected it into " + injectedInto + ".";
        if (events.size() < MAX_EVENTS) {
            events.add("INFO " + message);
        }
        publishQueue.offer(new TechnicalLogEvent(
                Instant.now().toString(),
                "system-ready",
                runId,
                "SPRING_CONTEXT",
                "INFO",
                SystemReadyProbe.class.getName(),
                Thread.currentThread().getName(),
                "system-ready-probe",
                message,
                "This proves local Spring bean creation and dependency injection only; Kafka has not received a record."
        ));
    }

    public synchronized void recordAttemptLimitReached(int attemptLimit) {
        String message = "Connection attempt limit reached after " + attemptLimit
                + " failures; closing the disposable scenario context.";
        events.add("INFO " + message);
        publishQueue.offer(new TechnicalLogEvent(
                Instant.now().toString(),
                "system-ready",
                runId,
                "PLATFORM",
                "INFO",
                SystemReadyKafkaLogCapture.class.getName(),
                Thread.currentThread().getName(),
                CLIENT_ID,
                message,
                "Kafka consumers normally retry indefinitely; this learning experiment closes its context after ten failed attempts."
        ));
    }

    private TechnicalLogEvent toTechnicalEvent(ILoggingEvent event, String message) {
        return new TechnicalLogEvent(
                Instant.ofEpochMilli(event.getTimeStamp()).toString(),
                "system-ready",
                runId,
                "KAFKA_CLIENT",
                event.getLevel().toString(),
                event.getLoggerName(),
                event.getThreadName(),
                CLIENT_ID,
                message,
                explanationForEvent(message)
        );
    }

    private String explain(String message) {
        if (message.contains("partitions assigned")) {
            return "The listener is connected and Kafka has assigned partitions to this consumer.";
        }
        if (message.contains("Successfully joined group")) {
            return "The consumer successfully joined its Kafka consumer group.";
        }
        if (message.contains("Discovered group coordinator")) {
            return "The consumer reached Kafka and discovered the broker coordinating its group.";
        }
        if (message.contains("Cluster ID")) {
            return "The client received cluster metadata, confirming communication with Kafka.";
        }
        if (message.contains("Subscribed to topic")) {
            return "The listener container started its consumer and subscribed to the configured topic.";
        }
        if (message.contains("could not be established")) {
            return "The listener container is running, but its consumer cannot reach the configured broker.";
        }
        if (message.contains("UNKNOWN_TOPIC_OR_PARTITION")) {
            return "Kafka has not resolved the new topic yet; this response is recoverable and the client will retry.";
        }
        if (message.contains("disconnected")) {
            return "The Kafka client disconnected from a broker node and will retry according to its configuration.";
        }
        return null;
    }

    private String explanationForEvent(String message) {
        if (message.contains("could not be established")) {
            int attempt = Math.min(connectionFailures.get(), CONNECTION_ATTEMPT_LIMIT);
            return "Failed connection attempt " + attempt + " of " + CONNECTION_ATTEMPT_LIMIT
                    + ". The experiment will close its Spring context after the final attempt.";
        }
        String kind = eventKind(message);
        if (kind == null || !explainedKinds.add(kind)) {
            return null;
        }
        return explain(message);
    }

    private String eventKind(String message) {
        if (message.contains("partitions assigned")) return "partitions-assigned";
        if (message.contains("Successfully joined group")) return "group-joined";
        if (message.contains("Discovered group coordinator")) return "coordinator-discovered";
        if (message.contains("Cluster ID")) return "cluster-metadata";
        if (message.contains("Subscribed to topic")) return "topic-subscribed";
        if (message.contains("could not be established")) return "connection-failed";
        if (message.contains("UNKNOWN_TOPIC_OR_PARTITION")) return "topic-pending";
        if (message.contains("Bootstrap broker")) return "bootstrap-disconnected";
        if (message.contains("Node -1 disconnected")) return "node-disconnected";
        return null;
    }

    private Logger logger(String name) {
        return (Logger) LoggerFactory.getLogger(name);
    }

    private void publishLoop() {
        while (running.get() || !publishQueue.isEmpty()) {
            try {
                TechnicalLogEvent event = publishQueue.take();
                producer.send(new ProducerRecord<>(topic, event.scenarioId(), event));
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException ignored) {
                // A logging failure must not break the scenario or recursively produce another log event.
            }
        }
    }

    @Override
    public void destroy() {
        kafkaLoggers.forEach(logger -> logger.detachAppender(this));
        stop();
        running.set(false);
        publisherThread.interrupt();
        TechnicalLogEvent queued;
        while ((queued = publishQueue.poll()) != null) {
            producer.send(new ProducerRecord<>(topic, queued.scenarioId(), queued));
        }
        producer.flush();
        producer.close(java.time.Duration.ofSeconds(2));
    }
}
