package io.drozda.sandbox.scenario.spi;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.context.ConfigurableApplicationContext;

import io.drozda.sandbox.technicallog.ManagedContextTechnicalLogPublisher;

class ManagedScenarioApplicationLauncherTest {

    @Test
    void shouldUseOneRunIdentityForManagedStartAndStop() {
        ManagedContextTechnicalLogPublisher logs = mock(ManagedContextTechnicalLogPublisher.class);
        ConfigurableApplicationContext context = mock(ConfigurableApplicationContext.class);
        ManagedScenarioApplicationLauncher launcher = new ManagedScenarioApplicationLauncher(logs);

        ConfigurableApplicationContext started = launcher.withinRun(
                "trade-flow", "browser-run-id",
                () -> launcher.start("trade-flow", () -> context));
        launcher.close(started);

        assertSame(context, started);
        InOrder order = inOrder(logs, context);
        order.verify(logs).begin("trade-flow", "browser-run-id", "CHILD_CONTEXT_STARTING");
        order.verify(logs).marker("CHILD_CONTEXT_STARTED", "INFO",
                "Managed Spring context started.",
                "The child context completed initialization and is ready for its scenario command.");
        order.verify(logs).end();
        order.verify(logs).begin("trade-flow", "browser-run-id", "CHILD_CONTEXT_STOPPING");
        order.verify(context).close();
        order.verify(logs).marker("CHILD_CONTEXT_STOPPED", "INFO",
                "Managed Spring context stopped.",
                "The child context released its listener containers, web server, and Spring beans.");
        order.verify(logs).end();
    }
}
