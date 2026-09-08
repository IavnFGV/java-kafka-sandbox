package io.drozda.sandbox.scenario.systemready;

import java.util.List;
import java.util.Map;

import org.springframework.stereotype.Component;

import io.drozda.sandbox.mediator.ScenarioCommand;
import io.drozda.sandbox.scenario.spi.ScenarioStarter;
import io.drozda.sandbox.visualization.ActiveScenarioRuntimeState;
import io.drozda.sandbox.visualization.RuntimeEventRequest;
import io.drozda.sandbox.visualization.ScenarioCatalog;
import io.drozda.sandbox.visualization.ScenarioGraph;
import io.drozda.sandbox.visualization.ScenarioRuntimeService;
import io.drozda.sandbox.scenario.systemready.app.SystemReadyScenarioStatus;

@Component
public class SystemReadyScenarioStarter implements ScenarioStarter {

    public static final String BASELINE_READINESS = "baseline-readiness";
    private static final long STEP_DELAY_MS = 650L;

    private final ScenarioCatalog scenarioCatalog;
    private final ScenarioRuntimeService scenarioRuntimeService;
    private final SystemReadyEnvironment systemReadyEnvironment;

    public SystemReadyScenarioStarter(
            ScenarioCatalog scenarioCatalog,
            ScenarioRuntimeService scenarioRuntimeService,
            SystemReadyEnvironment systemReadyEnvironment
    ) {
        this.scenarioCatalog = scenarioCatalog;
        this.scenarioRuntimeService = scenarioRuntimeService;
        this.systemReadyEnvironment = systemReadyEnvironment;
    }

    @Override
    public String scenarioId() {
        return "system-ready";
    }

    @Override
    public List<ScenarioCommand> commands() {
        return List.of(new ScenarioCommand(
                BASELINE_READINESS,
                "Run Baseline Readiness",
                "Confirm that the Spring app, publisher, listener, and Kafka-facing wiring are ready."
        ));
    }

    @Override
    public ActiveScenarioRuntimeState execute(String commandId, String invocationName) {
        return execute(commandId, invocationName, Map.of());
    }

    @Override
    public ActiveScenarioRuntimeState execute(String commandId, String invocationName, Map<String, String> parameters) {
        if (!BASELINE_READINESS.equals(commandId)) {
            throw new IllegalArgumentException("Unknown command for system-ready: " + commandId);
        }

        ScenarioGraph scenario = scenarioCatalog.scenarioById(scenarioId());
        String effectiveInvocationName = invocationName == null || invocationName.isBlank()
                ? scenario.title() + " Command"
                : invocationName.trim();
        boolean autoStartup = Boolean.parseBoolean(parameters.getOrDefault("listenerAutoStartup", "false"));
        BrokerAvailability availability = BrokerAvailability.from(parameters.get("brokerAvailability"));
        String runId = parameters.getOrDefault("technicalLogRunId", java.util.UUID.randomUUID().toString());
        SystemReadyScenarioStatus status = systemReadyEnvironment.baselineReadiness(
                effectiveInvocationName, autoStartup, availability, runId);

        scenarioRuntimeService.startActiveSession(scenario, effectiveInvocationName);
        scenarioRuntimeService.updateNodeDetail(scenario, "listener",
                "autoStartup=" + status.listenerAutoStartup());
        scenarioRuntimeService.updateNodeDetail(scenario, "kafka",
                "selected broker mode: " + status.brokerAvailability());
        pause();
        scenarioRuntimeService.updateActiveStep(scenario, 1);
        event(scenario, "component-ready", "spring-app", null, "Spring Context Ready", "READY");

        if (status.publisherReady()) {
            pause();
            scenarioRuntimeService.updateActiveStep(scenario, 2);
            event(scenario, "component-ready", "publisher", null, "Publisher Bean Ready", "READY");
        }

        if (status.listenerReady()) {
            pause();
            scenarioRuntimeService.updateActiveStep(scenario, 3);
            event(scenario, "component-ready", "listener", null,
                    status.listenerRunning() ? "Listener Bean Ready — container running"
                            : "Listener Bean Ready — container stopped",
                    status.listenerRunning() ? "RUNNING" : "WAITING");
        }

        if (status.kafkaTemplateReady()) {
            pause();
            scenarioRuntimeService.updateActiveStep(scenario, 4);
            event(scenario, "component-ready", null, null, "KafkaTemplate Bean Ready", "READY");
        }

        pause();
        scenarioRuntimeService.updateActiveStep(scenario, 5);
        String brokerLabel = status.brokerConnected()
                ? "Kafka connected; partitions assigned"
                : status.listenerRunning()
                        ? status.kafkaLogs().isEmpty()
                                ? "Kafka connection not established"
                                : "Kafka unavailable; connection attempt logged"
                        : "Kafka not checked; listener did not start";
        event(scenario, "component-ready", "kafka", null, brokerLabel,
                status.brokerConnected() ? "READY" : "WAITING");
        for (String logLine : status.kafkaLogs()) {
            event(scenario, "kafka-log", null, null, logLine, null);
        }

        pause();
        return scenarioRuntimeService.completeActiveSession(scenario);
    }

    private void event(
            ScenarioGraph scenario,
            String type,
            String nodeId,
            String edgeId,
            String label,
            String status
    ) {
        scenarioRuntimeService.applyRuntimeEvent(
                scenario,
                new RuntimeEventRequest(
                        scenario.id(),
                        type,
                        nodeId,
                        edgeId,
                        label,
                        null,
                        null,
                        status
                )
        );
    }

    private void pause() {
        try {
            Thread.sleep(STEP_DELAY_MS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Scenario playback was interrupted", exception);
        }
    }
}
