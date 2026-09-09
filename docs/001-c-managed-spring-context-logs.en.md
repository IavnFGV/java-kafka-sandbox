# 001-c. Observing a managed Spring context startup

[Русский](001-c-managed-spring-context-logs.ru.md)

Scenario 001 starts a separate Spring Boot context inside the platform application.
The platform manages it: it creates the context before an experiment, supplies the
selected settings, and closes it after Stop or the connection-attempt limit. The
backend console showed this process, but Live Technical Logs previously began too late.

## Why an internal appender misses startup

The first `SystemReadyKafkaLogCapture` was a bean of the child context. This creates a
cycle: Spring must first build the context and the appender before that appender can
observe anything. Early `Starting`, `Refreshing`, and web-server initialization logs
therefore happen before the observer exists.

This is a general observability rule: a lifecycle observer should not belong to the
object whose complete lifecycle it observes. Otherwise it cannot see that object's
creation and may also miss its final destruction.

## The external observer

`ManagedContextTechnicalLogPublisher` lives in the platform context. Before
`SpringApplicationBuilder.run()`, the environment associates capture with a
`scenarioId` and `runId`, attaches a temporary root Logback appender, and records
`CHILD_CONTEXT_STARTING`.

The managed application then starts while the observer already exists. Successful
startup produces a green `CHILD_CONTEXT_STARTED` marker; an exception produces a red
`CHILD_CONTEXT_START_FAILED`. The root appender is then detached so ordinary platform
logs cannot leak into the scenario.

Shutdown is symmetrical:
`CHILD_CONTEXT_STOPPING → context.close() → CHILD_CONTEXT_STOPPED`.

Kafka listener runtime events remain the responsibility of
`SystemReadyKafkaLogCapture`. The external observer excludes those logger categories
to avoid duplicates, and it also excludes technical-producer messages to prevent a
recursive log-send-log loop. Both capture paths use the same scenario and run IDs and
publish into the same single-partition technical-log topic.

The lifecycle marker proves Spring startup, probe markers prove local bean wiring,
and partition assignment proves consumer connectivity. None proves publication of a
business record; `KafkaTemplate.send()`, broker acknowledgement, partition, and offset
remain the subject of scenario 002.
