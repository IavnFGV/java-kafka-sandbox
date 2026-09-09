package io.drozda.sandbox.scenario.spi;

import java.util.IdentityHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.stereotype.Component;
import org.springframework.boot.web.context.WebServerApplicationContext;

import io.drozda.sandbox.technicallog.ManagedContextTechnicalLogPublisher;

@Component
public class ManagedScenarioApplicationLauncher {

    private final ManagedContextTechnicalLogPublisher technicalLogs;
    private final ThreadLocal<RunIdentity> requestedRun = new ThreadLocal<>();
    private final Map<ConfigurableApplicationContext, RunIdentity> contexts = new IdentityHashMap<>();

    public ManagedScenarioApplicationLauncher(ManagedContextTechnicalLogPublisher technicalLogs) {
        this.technicalLogs = technicalLogs;
    }

    public <T> T withinRun(String scenarioId, String runId, Supplier<T> action) {
        RunIdentity previous = requestedRun.get();
        requestedRun.set(new RunIdentity(scenarioId, normalizedRunId(runId)));
        try {
            return action.get();
        } finally {
            if (previous == null) requestedRun.remove();
            else requestedRun.set(previous);
        }
    }

    public synchronized ConfigurableApplicationContext start(
            String scenarioId,
            Supplier<ConfigurableApplicationContext> contextFactory
    ) {
        RunIdentity requested = requestedRun.get();
        String runId = requested != null && requested.scenarioId().equals(scenarioId)
                ? requested.runId()
                : UUID.randomUUID().toString();
        return start(scenarioId, runId, contextFactory);
    }

    public synchronized ConfigurableApplicationContext start(
            String scenarioId,
            String runId,
            Supplier<ConfigurableApplicationContext> contextFactory
    ) {
        RunIdentity identity = new RunIdentity(scenarioId, normalizedRunId(runId));
        technicalLogs.begin(identity.scenarioId(), identity.runId(), "CHILD_CONTEXT_STARTING");
        try {
            ConfigurableApplicationContext context = contextFactory.get();
            contexts.put(context, identity);
            technicalLogs.marker("CHILD_CONTEXT_STARTED", "INFO",
                    startedMessage(context),
                    "The child context completed initialization and is ready for its scenario command.");
            return context;
        } catch (RuntimeException exception) {
            technicalLogs.marker("CHILD_CONTEXT_START_FAILED", "ERROR",
                    "Managed Spring context failed to start: " + exception.getMessage(),
                    "Spring could not complete the child context initialization.");
            throw exception;
        } finally {
            technicalLogs.end();
        }
    }

    public synchronized void close(ConfigurableApplicationContext context) {
        if (context == null) return;
        RunIdentity identity = contexts.remove(context);
        if (identity == null) {
            context.close();
            return;
        }
        technicalLogs.begin(identity.scenarioId(), identity.runId(), "CHILD_CONTEXT_STOPPING");
        try {
            context.close();
            technicalLogs.marker("CHILD_CONTEXT_STOPPED", "INFO",
                    "Managed Spring context stopped.",
                    "The child context released its listener containers, web server, and Spring beans.");
        } catch (RuntimeException exception) {
            technicalLogs.marker("CHILD_CONTEXT_STOP_FAILED", "ERROR",
                    "Managed Spring context failed to stop: " + exception.getMessage(),
                    "Spring could not complete the child context shutdown.");
            throw exception;
        } finally {
            technicalLogs.end();
        }
    }

    private String startedMessage(ConfigurableApplicationContext context) {
        if (context instanceof WebServerApplicationContext webContext) {
            return "Managed Spring context started on http://localhost:"
                    + webContext.getWebServer().getPort() + ".";
        }
        return "Managed Spring context started.";
    }

    private String normalizedRunId(String runId) {
        return runId == null || runId.isBlank() ? UUID.randomUUID().toString() : runId;
    }

    private record RunIdentity(String scenarioId, String runId) {
    }
}
