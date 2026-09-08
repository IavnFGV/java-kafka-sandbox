package io.drozda.sandbox.scenario.spi;

import java.util.Map;

import io.drozda.sandbox.mediator.ScenarioEnvironmentStatus;

public interface ScenarioEnvironment {

    String scenarioId();

    ScenarioEnvironmentStatus start();

    default ScenarioEnvironmentStatus start(Map<String, String> parameters) {
        return start();
    }

    ScenarioEnvironmentStatus stop();

    ScenarioEnvironmentStatus reset();

    ScenarioEnvironmentStatus status();
}
