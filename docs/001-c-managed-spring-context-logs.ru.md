# 001-c. Как увидеть запуск управляемого Spring context

[English](001-c-managed-spring-context-logs.en.md)

В сценарии 001 приложение внутри приложения запускает отдельный Spring Boot context.
Он управляемый: платформа создаёт его перед опытом, передаёт выбранные настройки и
закрывает после Stop или достижения лимита ошибок. В backend-консоли этот процесс
виден, но раньше страница Live Technical Logs начинала историю слишком поздно.

## Почему внутренний appender пропускает начало

Первый вариант `SystemReadyKafkaLogCapture` был бином дочернего context. Получался
замкнутый круг: чтобы appender начал работать, Spring сначала должен был создать
context и сам appender. Поэтому ранние сообщения `Starting`, `Refreshing` и часть
создания web server происходили до появления наблюдателя.

Это общий принцип observability: наблюдатель жизненного цикла не должен принадлежать
объекту, весь жизненный цикл которого он наблюдает. Иначе он не увидит создание и
может не увидеть корректное уничтожение этого объекта.

## Внешний наблюдатель

`ManagedContextTechnicalLogPublisher` живёт в основном context платформы. Все
scenario environments запускают приложения через общий
`ManagedScenarioApplicationLauncher`. Перед `SpringApplicationBuilder.run()` launcher
выполняет три действия:

1. связывает наблюдение с `scenarioId` и `runId`;
2. подключает временный appender к корневому Logback logger;
3. записывает маркер `CHILD_CONTEXT_STARTING`.

После этого запускается управляемое приложение. Наблюдатель уже существует и
переводит его startup-записи в `TechnicalLogEvent`. После успешного `run()` появляется
зелёный маркер `CHILD_CONTEXT_STARTED`; при исключении — красный
`CHILD_CONTEXT_START_FAILED`. Затем временный root-appender отключается, чтобы в
сценарий не попадали обычные логи основной платформы.

При остановке выполняется симметричная последовательность:
`CHILD_CONTEXT_STOPPING → context.close() → CHILD_CONTEXT_STOPPED`. Последний маркер
зелёный и означает, что Spring завершил закрытие listener container, web server и
бинов управляемого приложения. Исключение при закрытии формирует красный
`CHILD_CONTEXT_STOP_FAILED`.

```mermaid
sequenceDiagram
    participant P as Platform context
    participant O as Lifecycle observer
    participant C as Managed Spring context
    participant K as platform-technical-logs

    P->>O: begin(scenarioId, runId)
    O->>K: CHILD_CONTEXT_STARTING
    P->>C: SpringApplicationBuilder.run()
    C-->>O: Spring and web-server logs
    O->>K: structured TechnicalLogEvent records
    P->>O: CHILD_CONTEXT_STARTED + end()
    P->>O: begin(STOPPING)
    P->>C: close()
    P->>O: CHILD_CONTEXT_STOPPED + end()
```

## Почему используются два уровня захвата

Logback context общий для основной и дочерней Spring-конфигурации. Постоянный appender
на root logger смешал бы сообщения платформы со сценарием. Поэтому внешний
наблюдатель включается только на ограниченные фазы запуска и остановки.

Kafka runtime-события listener — подписка, поиск coordinator, join group, assignment
и ошибки соединения — продолжает собирать сценарный `SystemReadyKafkaLogCapture`.
Внешний appender исключает эти logger-ы, поэтому одна backend-запись не появляется на
странице дважды. Оба потока используют одинаковые `scenarioId` и `runId` и сходятся в
одной Kafka partition. Окончательный порядок страницы задают Kafka offsets; события от
двух producer-ов, возникшие почти одновременно, могут взаимно чередоваться.

Отдельно исключены сообщения технических producer-ов. Иначе отправка строки лога в
Kafka могла бы породить новый producer log, тот — ещё одну отправку, и так далее.

Mediator устанавливает `scenarioId` и браузерный `technicalLogRunId` один раз вокруг
всей команды. Launcher переносит эту correlation на каждый context, даже если starter
закрывает первое приложение и создаёт новое внутри того же опыта. Соответствие context
и run ID хранится до `close()`, поэтому shutdown всегда дописывается в историю именно
того запуска, которому принадлежало приложение. Прямой ручной `environment/start`
без команды получает автоматически созданный run ID.

Lifecycle-наблюдение через launcher применяется ко всем существующим environments.
Специализированная расшифровка Kafka runtime-событий пока есть только у сценария 001;
остальные сценарии уже показывают Spring startup/shutdown, а их предметные Kafka-маркеры
нужно добавлять отдельно по мере разработки.

## Что доказывают события

- `CHILD_CONTEXT_STARTED` доказывает успешное завершение Spring Boot startup;
- маркеры probe доказывают создание и injection нужных бинов;
- `Subscribed` доказывает запуск listener container;
- `partitions assigned` доказывает связь с broker и участие consumer в группе;
- ни одно из этих событий не доказывает публикацию бизнес-record.

Отправка через `KafkaTemplate.send()`, broker acknowledgement, partition и offset
остаются предметом сценария 002.
