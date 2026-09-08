package io.drozda.sandbox.technicallog;

public record TechnicalLogEvent(
        String timestamp,
        String scenarioId,
        String runId,
        String source,
        String level,
        String logger,
        String thread,
        String clientId,
        String message,
        String explanation
) {
}
