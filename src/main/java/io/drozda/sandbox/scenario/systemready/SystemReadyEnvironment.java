package io.drozda.sandbox.scenario.systemready;

import java.util.UUID;

import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.boot.web.context.WebServerApplicationContext;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

import io.drozda.sandbox.mediator.ScenarioEnvironmentStatus;
import io.drozda.sandbox.scenario.spi.ScenarioEnvironment;
import io.drozda.sandbox.scenario.systemready.app.SystemReadyScenarioApplication;
import io.drozda.sandbox.scenario.systemready.app.SystemReadyScenarioCommandRequest;
import io.drozda.sandbox.scenario.systemready.app.SystemReadyScenarioStatus;

@Component
public class SystemReadyEnvironment implements ScenarioEnvironment {

    private static final int UNAVAILABLE_OBSERVATION_SECONDS = 5;
    private final RestClient.Builder restClientBuilder;
    private volatile ConfigurableApplicationContext applicationContext;
    private volatile String baseUrl;

    public SystemReadyEnvironment(RestClient.Builder restClientBuilder) {
        this.restClientBuilder = restClientBuilder;
    }

    @Override
    public String scenarioId() {
        return "system-ready";
    }

    @Override
    public synchronized ScenarioEnvironmentStatus start() {
        if (applicationContext == null) {
            startContext(false, BrokerAvailability.AVAILABLE, UUID.randomUUID().toString());
        }

        return toEnvironmentStatus("STARTED", "Started system-ready scenario app.", fetchStatus());
    }

    private void startContext(boolean autoStartup, BrokerAvailability availability, String runId) {
        String bootstrapServers = availability == BrokerAvailability.AVAILABLE
                ? "host.docker.internal:9092"
                : "127.0.0.1:1";
        applicationContext = new SpringApplicationBuilder(SystemReadyScenarioApplication.class)
                .web(WebApplicationType.SERVLET)
                .run(
                        "--scenario.system-ready.enabled=true",
                        "--server.port=0",
                        "--spring.application.name=system-ready-scenario-app",
                        "--spring.kafka.bootstrap-servers=" + bootstrapServers,
                        "--platform.kafka.bootstrap-servers=host.docker.internal:9092",
                        "--app.kafka.topics.technical-logs=platform-technical-logs",
                        "--spring.kafka.consumer.client-id=system-ready-listener",
                        "--scenario.system-ready.listener-auto-startup=" + autoStartup,
                        "--scenario.system-ready.broker-availability=" + availability,
                        "--scenario.system-ready.run-id=" + runId,
                        "--spring.kafka.consumer.group-id=system-ready-" + UUID.randomUUID(),
                        "--app.kafka.topics.system-ready=system-ready-" + UUID.randomUUID(),
                        "--spring.kafka.consumer.properties.spring.json.trusted.packages=io.drozda.sandbox.scenario.systemready.model",
                        "--spring.kafka.consumer.properties.spring.json.value.default.type=io.drozda.sandbox.scenario.systemready.model.TradeEvent"
                );
        WebServerApplicationContext webContext = (WebServerApplicationContext) applicationContext;
        baseUrl = "http://localhost:" + webContext.getWebServer().getPort();
    }

    @Override
    public synchronized ScenarioEnvironmentStatus stop() {
        if (applicationContext != null) {
            applicationContext.close();
            applicationContext = null;
            baseUrl = null;
        }

        return new ScenarioEnvironmentStatus(
                scenarioId(),
                "STOPPED",
                "Stopped system-ready scenario app.",
                false,
                false,
                false
        );
    }

    @Override
    public synchronized ScenarioEnvironmentStatus reset() {
        if (applicationContext == null) {
            return start();
        }

        SystemReadyScenarioStatus status = client().post()
                .uri("/internal/system-ready/reset")
                .retrieve()
                .body(SystemReadyScenarioStatus.class);

        return toEnvironmentStatus("RESET", "Reset system-ready scenario app state.", status);
    }

    @Override
    public synchronized ScenarioEnvironmentStatus status() {
        if (applicationContext == null) {
            return new ScenarioEnvironmentStatus(
                    scenarioId(),
                    "STOPPED",
                    "System-ready scenario app is not running.",
                    false,
                    false,
                    false
            );
        }

        return toEnvironmentStatus("STARTED", "System-ready scenario app is running.", fetchStatus());
    }

    public synchronized SystemReadyScenarioStatus baselineReadiness(String invocationName) {
        return baselineReadiness(
                invocationName, false, BrokerAvailability.AVAILABLE, UUID.randomUUID().toString());
    }

    public synchronized SystemReadyScenarioStatus baselineReadiness(
            String invocationName,
            boolean autoStartup,
            BrokerAvailability availability,
            String runId
    ) {
        if (applicationContext != null) {
            applicationContext.close();
            applicationContext = null;
            baseUrl = null;
        }
        startContext(autoStartup, availability, runId);
        awaitObservableOutcome(autoStartup, availability);

        SystemReadyScenarioStatus status = client().post()
                .uri("/internal/system-ready/commands/{commandId}", SystemReadyScenarioStarter.BASELINE_READINESS)
                .body(new SystemReadyScenarioCommandRequest(invocationName))
                .retrieve()
                .body(SystemReadyScenarioStatus.class);
        if (autoStartup && availability == BrokerAvailability.UNAVAILABLE) {
            stopListenerAfterObservation();
        }
        return status;
    }

    private void awaitObservableOutcome(boolean autoStartup, BrokerAvailability availability) {
        if (!autoStartup) {
            return;
        }
        int timeoutSeconds = availability == BrokerAvailability.AVAILABLE
                ? 10
                : UNAVAILABLE_OBSERVATION_SECONDS;
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(timeoutSeconds);
        while (System.nanoTime() < deadline) {
            SystemReadyScenarioStatus status = fetchStatus();
            if (availability == BrokerAvailability.AVAILABLE && status.brokerConnected()) {
                return;
            }
            try {
                Thread.sleep(100L);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private void stopListenerAfterObservation() {
        applicationContext.getBean(SystemReadyKafkaLogCapture.class)
                .recordObservationTimeout(UNAVAILABLE_OBSERVATION_SECONDS);
        var container = applicationContext.getBean(KafkaListenerEndpointRegistry.class)
                .getListenerContainer("system-ready-listener");
        if (container != null && container.isRunning()) {
            container.stop();
        }
    }

    private SystemReadyScenarioStatus fetchStatus() {
        return client().get()
                .uri("/internal/system-ready/status")
                .retrieve()
                .body(SystemReadyScenarioStatus.class);
    }

    private RestClient client() {
        return restClientBuilder.baseUrl(baseUrl).build();
    }

    private ScenarioEnvironmentStatus toEnvironmentStatus(
            String lifecycleState,
            String detail,
            SystemReadyScenarioStatus status
    ) {
        return new ScenarioEnvironmentStatus(
                scenarioId(),
                lifecycleState,
                detail,
                status.publisherReady(),
                status.listenerReady(),
                status.kafkaTemplateReady()
        );
    }
}
