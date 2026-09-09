# 001. Что значит «Spring Boot приложение готово к работе с Kafka»

[English](001-system-ready.en.md)

[Как технические логи сохраняются и воспроизводятся через Kafka](001-b-kafka-backed-technical-logs.ru.md)

[Как увидеть запуск управляемого Spring context](001-c-managed-spring-context-logs.ru.md)

## Было / стало

- Было: создание `KafkaTemplate` ошибочно воспринималось как доступность broker.
- Стало: входные параметры позволяют независимо проверить запуск listener container и доступность broker.

Перед отправкой первого сообщения полезно проверить базовую конструкцию приложения.
Внутри отдельного Spring context сценария находятся два компонента: [`TradeEventPublisher`](../src/main/java/io/drozda/sandbox/scenario/systemready/producer/TradeEventPublisher.java#L18) и
[`TradeEventListener`](../src/main/java/io/drozda/sandbox/scenario/systemready/consumer/TradeEventListener.java#L13). Publisher использует созданный Spring объект `KafkaTemplate`,
а listener объявляет метод с `@KafkaListener`.

Снаружи расположен Kafka broker. Он хранит записи в partitions и отдаёт их
consumer-группам. Важно не смешивать две разные проверки: создание Kafka-компонентов
в Spring и реальное подключение к broker.

Перед запуском `001 System Ready` можно независимо выбрать `autoStartup` listener-а
и доступность Kafka broker. Для доступного broker используется обычный адрес проекта,
для недоступного — заведомо закрытый локальный порт. Каждая комбинация пересоздаёт
отдельный Spring Boot context, потому что эти параметры применяются при создании
Kafka-клиента.

Медиатор запускает отдельный Spring Boot context.
Специальный probe получает через dependency injection publisher, listener и
`KafkaTemplate`. Если context успешно создан и все зависимости присутствуют,
визуализатор последовательно подсвечивает внутренние компоненты приложения.

При `autoStartup=false` listener bean и его container существуют, но container не
запускается: доступность Kafka никак не проявляется. При `autoStartup=true` consumer
начинает подключаться. С доступным broker он получает partition assignment, а с
недоступным продолжает попытки и пишет ошибки соединения.
Чтобы учебный сценарий не оставлял consumer переподключаться бесконечно, платформа
считает ошибки соединения. После десятой ошибки она фиксирует достижение лимита в
техническом логе и закрывает весь дочерний Spring context. Это ограничение сценария,
а не стандартное поведение Kafka consumer.

Специальный Logback appender перехватывает только сообщения Kafka-клиента с `client.id`
этого сценария и добавляет их в runtime log. Фактические состояния container и
assignment берутся из `KafkaListenerEndpointRegistry`; текст лога служит объяснением,
а не источником истины.

Наличие `KafkaTemplate`
означает только, что producer client сконфигурирован в Spring. Оно не доказывает,
что broker доступен, topic существует, сообщение получило acknowledgement или
listener получил partition assignment.

Зачем нужен настолько простой сценарий? Он разделяет два класса проблем. Если
Spring context не стартует, мы ищем ошибку в конфигурации и создании бинов. Если
бины созданы, но сообщение не проходит, следующая зона поиска — сеть, broker,
topic, сериализация, consumer group и offsets.

Короткий вывод для собеседования: готовый `KafkaTemplate` — это готовность клиента,
а не подтверждение работоспособности Kafka. Настоящую end-to-end готовность можно
доказать только реальной отправкой и получением сообщения. Этим займётся сценарий
`002 Trade Event Flow`.

## Основная логика в коде

- [`SystemReadyProbe`](../src/main/java/io/drozda/sandbox/scenario/systemready/SystemReadyProbe.java#L25) — Проверка наличия внедрённых компонентов.
- [`SystemReadyScenarioStarter`](../src/main/java/io/drozda/sandbox/scenario/systemready/SystemReadyScenarioStarter.java#L51) — Отображение результата проверки Spring wiring.

## Изоляция компонентов

Publisher, listener и модель `TradeEvent` находятся в `scenario.systemready`
(подпакеты `producer`, `consumer`, `model`). Они не создаются в основном context
платформы. Их импортирует только условная `SystemReadyScenarioApplication`, которую
environment включает аргументом `scenario.system-ready.enabled=true`.
Topic/group и настройки JSON-модели также задаёт environment, а не общий YAML.

Listener получает `autoStartup` из параметра запуска. Поэтому один сценарий показывает
все четыре комбинации запуска container и доступности broker. Реальную отправку и
получение по-прежнему проверяет 002. Устаревший `PublisherInjectionTest` удалён;
`AllComponentsTest` проверяет изоляцию, готовность, Stop и повторный запуск.

`@VisualAction` и его аспект удалены: это был эксперимент с логированием вызовов,
не связанный с текущей timeline. События UI формирует `SystemReadyScenarioStarter`.
