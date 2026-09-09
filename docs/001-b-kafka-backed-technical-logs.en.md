# 001-b. How the platform stores and replays technical logs through Kafka

[Русский](001-b-kafka-backed-technical-logs.ru.md)

[Observing a managed Spring context startup](001-c-managed-spring-context-logs.en.md)

The mandatory cross-scenario contract is defined in
[Scenario technical-log contract](platform-architecture.en.md#scenario-technical-log-contract).

A regular backend log is inconvenient for interactive learning: users must find one
relevant line among Spring, Kafka, and unrelated scenario output. The platform now
provides a separate Live Technical Logs page instead.

The platform's Kafka broker is required infrastructure. At startup it creates the
single-partition `platform-technical-logs` topic. Scenario Kafka remains an independent
setting. Scenario 001 can point its consumer at a closed port while its appender still
publishes diagnostic events to the working platform broker.

The appender converts selected Logback records into structured events containing the
timestamp, scenario, run ID, level, logger, thread, client ID, message, and a concise
explanation. A dedicated worker drains a bounded queue, so logging never blocks the
Kafka listener. The technical producer has its own client ID and the appender accepts
only scenario-consumer messages, preventing a recursive log-send-log loop.

Not every important fact naturally appears in the Kafka client log. When
`SystemReadyProbe` is created, it explicitly publishes three structured markers:
Spring created and injected `TradeEventPublisher`, `TradeEventListener`, and
`KafkaTemplate`. These markers prove local wiring only. The publisher sends no record
in scenario 001; the first `KafkaTemplate.send()` and broker acknowledgement belong to
scenario 002. A publisher has no listener-like `autoStartup` setting: it is an ordinary
invoked bean, while the Kafka producer is created lazily on the first send.

The page reads the partition by offset. Kafka is the only source of history and the
offset is the replay cursor, so refreshing the page can reproduce earlier records.
The run ID separates the current execution from previous experiments, while the level
filter keeps the view focused.

`Replay from start` clears the browser rows, resets the offset cursor to `-1`, and
reads the selected run's history from Kafka again. It also discards a response that
may have been requested before the click, preventing an old cursor from overwriting
the reset.
Auto-scroll runs only when Kafka returns new events. Empty polls and level-filter
changes do not reset the user's current reading position.

For an unavailable broker, the platform counts connection failures. After the tenth
failure, it publishes an explicit limit event and closes the child Spring context;
otherwise a Kafka consumer would keep reconnecting forever. Every connection failure
is numbered from `1 of 10` through `10 of 10` and highlighted. For other repeated
events, only the first event of each semantic type receives an explanation.

The practical takeaway is that Kafka is both the subject of the experiment and its
observability mechanism. The same append-only log model explains Kafka and the
learning platform itself.
