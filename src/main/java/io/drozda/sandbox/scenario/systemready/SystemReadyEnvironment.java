package io.drozda.sandbox.scenario.systemready;

import java.util.UUID;
import java.util.Map;

import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.boot.web.context.WebServerApplicationContext;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import io.drozda.sandbox.mediator.ScenarioEnvironmentStatus;
import io.drozda.sandbox.scenario.spi.ScenarioEnvironment;
import io.drozda.sandbox.scenario.systemready.app.SystemReadyScenarioApplication;
import io.drozda.sandbox.scenario.systemready.app.SystemReadyScenarioCommandRequest;
import io.drozda.sandbox.scenario.systemready.app.SystemReadyScenarioStatus;
import io.drozda.sandbox.technicallog.ManagedContextTechnicalLogPublisher;

@Component
public class SystemReadyEnvironment implements ScenarioEnvironment {

    private final RestClient.Builder restClientBuilder;
    private final ManagedContextTechnicalLogPublisher technicalLogs;
    private volatile ConfigurableApplicationContext applicationContext;
    private volatile String baseUrl;
    private volatile boolean currentAutoStartup;
    private volatile BrokerAvailability currentAvailability;
    private volatile String currentRunId;

    public SystemReadyEnvironment(
            RestClient.Builder restClientBuilder,
            ManagedContextTechnicalLogPublisher technicalLogs
    ) {
        this.restClientBuilder = restClientBuilder;
        this.technicalLogs = technicalLogs;
    }

    @Override
    public String scenarioId() {
        return "system-ready";
    }

    @Override
    public synchronized ScenarioEnvironmentStatus start() {
        ensureContext(false, BrokerAvailability.AVAILABLE, null);

        return toEnvironmentStatus("STARTED", "Started system-ready scenario app.", fetchStatus());
    }

    @Override
    public synchronized ScenarioEnvironmentStatus start(Map<String, String> parameters) {
        boolean autoStartup = Boolean.parseBoolean(parameters.getOrDefault("listenerAutoStartup", "false"));
        BrokerAvailability availability = BrokerAvailability.from(parameters.get("brokerAvailability"));
        ensureContext(autoStartup, availability, parameters.get("technicalLogRunId"));
        return toEnvironmentStatus("STARTED", "Started system-ready scenario app.", fetchStatus());
    }

    private void ensureContext(boolean autoStartup, BrokerAvailability availability, String requestedRunId) {
        boolean requestedRunMatches = requestedRunId == null || requestedRunId.isBlank()
                || requestedRunId.equals(currentRunId);
        if (applicationContext != null
                && currentAutoStartup == autoStartup
                && currentAvailability == availability
                && requestedRunMatches) {
            return;
        }
        closeContext();
        startContext(autoStartup, availability,
                requestedRunId == null || requestedRunId.isBlank()
                        ? UUID.randomUUID().toString()
                        : requestedRunId);
    }

    private void startContext(boolean autoStartup, BrokerAvailability availability, String runId) {
        String bootstrapServers = availability == BrokerAvailability.AVAILABLE
                ? "host.docker.internal:9092"
                : "127.0.0.1:1";
        technicalLogs.begin(scenarioId(), runId, "CHILD_CONTEXT_STARTING");
        try {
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
            currentAutoStartup = autoStartup;
            currentAvailability = availability;
            currentRunId = runId;
            technicalLogs.marker("CHILD_CONTEXT_STARTED", "INFO",
                    "Managed Spring context started on " + baseUrl + ".",
                    "The child context completed initialization and is ready for the scenario command.");
        } catch (RuntimeException exception) {
            technicalLogs.marker("CHILD_CONTEXT_START_FAILED", "ERROR",
                    "Managed Spring context failed to start: " + exception.getMessage(),
                    "Spring could not complete the child context initialization.");
            throw exception;
        } finally {
            technicalLogs.end();
        }
    }

    @Override
    public synchronized ScenarioEnvironmentStatus stop() {
        closeContext();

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
        ensureContext(autoStartup, availability, runId);
        awaitObservableOutcome(autoStartup, availability);

        SystemReadyScenarioStatus status = client().post()
                .uri("/internal/system-ready/commands/{commandId}", SystemReadyScenarioStarter.BASELINE_READINESS)
                .body(new SystemReadyScenarioCommandRequest(invocationName))
                .retrieve()
                .body(SystemReadyScenarioStatus.class);
        if (autoStartup && availability == BrokerAvailability.UNAVAILABLE) {
            closeContextAfterAttemptLimit();
        }
        return status;
    }

    private void awaitObservableOutcome(boolean autoStartup, BrokerAvailability availability) {
        if (!autoStartup) {
            return;
        }
        int timeoutSeconds = availability == BrokerAvailability.AVAILABLE ? 10 : 30;
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(timeoutSeconds);
        while (System.nanoTime() < deadline) {
            SystemReadyScenarioStatus status = fetchStatus();
            if (availability == BrokerAvailability.AVAILABLE && status.brokerConnected()) {
                return;
            }
            if (availability == BrokerAvailability.UNAVAILABLE
                    && applicationContext.getBean(SystemReadyKafkaLogCapture.class)
                    .connectionFailureCount() >= SystemReadyKafkaLogCapture.CONNECTION_ATTEMPT_LIMIT) {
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

    private void closeContextAfterAttemptLimit() {
        applicationContext.getBean(SystemReadyKafkaLogCapture.class)
                .recordAttemptLimitReached(SystemReadyKafkaLogCapture.CONNECTION_ATTEMPT_LIMIT);
        closeContext();
    }

    private void closeContext() {
        if (applicationContext != null) {
            String runId = currentRunId != null ? currentRunId : UUID.randomUUID().toString();
            technicalLogs.begin(scenarioId(), runId, "CHILD_CONTEXT_STOPPING");
            try {
                applicationContext.close();
                technicalLogs.marker("CHILD_CONTEXT_STOPPED", "INFO",
                        "Managed Spring context stopped.",
                        "The child context released its listener container, web server, and Spring beans.");
            } finally {
                technicalLogs.end();
            }
        }
        applicationContext = null;
        baseUrl = null;
        currentAvailability = null;
        currentRunId = null;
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
