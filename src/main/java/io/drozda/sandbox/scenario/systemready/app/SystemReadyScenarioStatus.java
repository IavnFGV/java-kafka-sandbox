package io.drozda.sandbox.scenario.systemready.app;

import java.util.List;

public record SystemReadyScenarioStatus(
        String scenarioId,
        String invocationName,
        boolean publisherReady,
        boolean listenerReady,
        boolean kafkaTemplateReady,
        boolean listenerAutoStartup,
        boolean listenerRunning,
        boolean brokerConnected,
        String brokerAvailability,
        List<String> kafkaLogs
) {
}
