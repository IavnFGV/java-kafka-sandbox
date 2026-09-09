package io.drozda.sandbox.technicallog;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.stereotype.Component;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;

@Component
public class ManagedContextTechnicalLogPublisher extends AppenderBase<ILoggingEvent> implements DisposableBean {

    private static final String PRODUCER_CLIENT_ID = "managed-context-technical-log-producer";
    private static final int MAX_QUEUED_EVENTS = 2_000;

    private final BlockingQueue<TechnicalLogEvent> queue = new ArrayBlockingQueue<>(MAX_QUEUED_EVENTS);
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final KafkaProducer<String, TechnicalLogEvent> producer;
    private final String topic;
    private final Logger rootLogger;
    private final Thread publisherThread;
    private volatile Capture capture;

    public ManagedContextTechnicalLogPublisher(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            @Value("${app.kafka.topics.technical-logs}") String topic
    ) {
        this.topic = topic;
        producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.CLIENT_ID_CONFIG, PRODUCER_CLIENT_ID,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class,
                ProducerConfig.ACKS_CONFIG, "1"
        ));
        rootLogger = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
        setContext(rootLogger.getLoggerContext());
        setName("managed-context-technical-log-capture");
        start();
        publisherThread = new Thread(this::publishLoop, "managed-context-log-publisher");
        publisherThread.setDaemon(true);
        publisherThread.start();
    }

    public synchronized void begin(String scenarioId, String runId, String phase) {
        capture = new Capture(scenarioId, runId);
        rootLogger.addAppender(this);
        marker(phase, "INFO", "Managed Spring context is entering the " + phase.toLowerCase() + " phase.",
                "The platform observer is already active, so the managed context lifecycle can now be recorded.");
    }

    public synchronized void marker(String name, String level, String message, String explanation) {
        Capture current = capture;
        if (current == null) {
            return;
        }
        queue.offer(new TechnicalLogEvent(
                Instant.now().toString(), current.scenarioId(), current.runId(),
                markerSource(name), level, ManagedContextTechnicalLogPublisher.class.getName(),
                Thread.currentThread().getName(), "managed-context", message, explanation
        ));
    }

    public synchronized void end() {
        rootLogger.detachAppender(this);
        capture = null;
    }

    @Override
    protected void append(ILoggingEvent event) {
        Capture current = capture;
        if (current == null || isTechnicalPublisherEvent(event) || isScenarioKafkaRuntimeEvent(event)) {
            return;
        }
        queue.offer(new TechnicalLogEvent(
                Instant.ofEpochMilli(event.getTimeStamp()).toString(),
                current.scenarioId(), current.runId(), source(event.getLoggerName()),
                event.getLevel().toString(), event.getLoggerName(), event.getThreadName(),
                "managed-context", event.getFormattedMessage(), explanation(event)
        ));
    }

    private boolean isTechnicalPublisherEvent(ILoggingEvent event) {
        return event.getThreadName().contains("managed-context-log-publisher")
                || event.getFormattedMessage().contains(PRODUCER_CLIENT_ID)
                || event.getFormattedMessage().contains("platform-technical-log-producer");
    }

    private boolean isScenarioKafkaRuntimeEvent(ILoggingEvent event) {
        return event.getLoggerName().startsWith("org.apache.kafka")
                || event.getLoggerName().equals("org.springframework.kafka.listener.KafkaMessageListenerContainer");
    }

    private String source(String loggerName) {
        if (loggerName.startsWith("org.springframework")) return "SPRING_BOOT";
        if (loggerName.startsWith("org.apache.catalina")) return "WEB_SERVER";
        return "MANAGED_CONTEXT_LOG";
    }

    private String explanation(ILoggingEvent event) {
        String message = event.getFormattedMessage();
        if (message.contains("Root WebApplicationContext: initialization completed")) {
            return "Spring finished creating and wiring the managed application context.";
        }
        if (message.contains("Tomcat started on port")) {
            return "The managed application's embedded HTTP server is accepting connections.";
        }
        if (event.getLevel().isGreaterOrEqual(Level.ERROR)) {
            return "An error occurred while the managed context lifecycle was being observed.";
        }
        return null;
    }

    private String markerSource(String name) {
        if (name.endsWith("FAILED")) return "MANAGED_CONTEXT_FAILURE";
        if (name.endsWith("STARTED") || name.endsWith("STOPPED")) return "MANAGED_CONTEXT_SUCCESS";
        return "MANAGED_CONTEXT_LIFECYCLE";
    }

    private void publishLoop() {
        while (running.get() || !queue.isEmpty()) {
            try {
                TechnicalLogEvent event = queue.take();
                producer.send(new ProducerRecord<>(topic, event.scenarioId(), event));
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException ignored) {
                // Observability must never break the managed scenario.
            }
        }
    }

    @Override
    public synchronized void destroy() {
        end();
        stop();
        running.set(false);
        publisherThread.interrupt();
        TechnicalLogEvent event;
        while ((event = queue.poll()) != null) {
            producer.send(new ProducerRecord<>(topic, event.scenarioId(), event));
        }
        producer.flush();
        producer.close(Duration.ofSeconds(2));
    }

    private record Capture(String scenarioId, String runId) {
    }
}
