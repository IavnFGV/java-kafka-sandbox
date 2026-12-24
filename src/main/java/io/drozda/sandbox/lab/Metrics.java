package io.drozda.sandbox.lab;

import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import io.drozda.sandbox.lab.LabConsumer.Handled;
import io.drozda.sandbox.lab.LabSession.Stored;

/** Measurements used by goals and hints. Everything is computed from broker content and client callbacks. */
final class Metrics {

    static final Map<String, String> CATALOG = Map.ofEntries(
            Map.entry("topic.records", "сколько записей лежит в топике of (можно key, type)"),
            Map.entry("topic.partitions", "сколько разделов у топика of"),
            Map.entry("topic.partitionsUsed", "в скольких разделах топика of лежат события (можно key)"),
            Map.entry("topic.duplicates", "сколько лишних копий одного события в топике of"),
            Map.entry("topic.orphans", "событий в топике of, для которых нет заказа в базе"),
            Map.entry("consumer.running", "1, если консьюмер of работает"),
            Map.entry("consumer.partitions", "сколько разделов у консьюмера of"),
            Map.entry("consumer.processed", "сколько событий успешно обработал консьюмер of (можно key, type)"),
            Map.entry("consumer.unprocessed", "событий в топике topic, которые сам консьюмер of не обработал"),
            Map.entry("consumer.revoked", "сколько разделов консьюмер of отдал при ребалансировках"),
            Map.entry("group.running", "сколько живых участников в группе of"),
            Map.entry("group.idle", "сколько живых участников группы of без разделов"),
            Map.entry("group.processed", "сколько разных событий обработала группа of (можно key, type)"),
            Map.entry("group.repeats", "сколько раз группа of обработала уже обработанное событие"),
            Map.entry("group.unprocessed", "событий в топике topic, которые группа of не обработала успешно"),
            Map.entry("group.unhandled", "событий в топике topic, с которыми группа of ничего не решила"),
            Map.entry("group.outOfOrder", "сколько раз группа of обработала события одного ключа не по порядку"),
            Map.entry("group.finishedMs", "через сколько мс после последнего действия группа of закончила события ключа key"),
            Map.entry("group.lag", "отставание группы of: конец раздела минус commit (можно topic)"),
            Map.entry("db.rows", "строк в базе (можно of: сервис, key, type)"),
            Map.entry("db.duplicates", "повторных строк на одно событие (можно of: сервис)"),
            Map.entry("db.sum", "сумма amount в базе (можно of: сервис, key)"),
            Map.entry("db.missing", "событий топика topic, которых нет в базе у сервиса of"),
            Map.entry("db.unpublished", "заказов в базе, о которых нет события в топике of"),
            Map.entry("send.acked", "подтверждённых отправок (можно of: топик)"),
            Map.entry("send.failed", "отправок с ошибкой (можно of: топик)"),
            Map.entry("send.lostSilently", "отправок без ошибки, которых нет в топике of"),
            Map.entry("producer.requests", "сколько запросов отправил продюсер of"),
            Map.entry("producer.batchSize", "средний размер пакета продюсера of, байт"),
            Map.entry("producer.compression", "сжатие продюсера of, процентов от исходного"),
            Map.entry("service.received", "сколько заказов получил напрямую сервис of (можно key)"),
            Map.entry("fact.count", "сколько раз случился факт of (можно actor)"),
            Map.entry("action.used", "сколько раз использовано действие of"));

    private final LabSession session;

    Metrics(LabSession session) {
        this.session = session;
    }

    boolean all(List<Map<String, Object>> checks) {
        return checks.stream().allMatch(check -> holds(new Args(check)));
    }

    private boolean holds(Args check) {
        double value = value(check);
        return (!check.has("eq") || value == check.number("eq", 0))
                && (!check.has("min") || value >= check.number("min", 0))
                && (!check.has("max") || value <= check.number("max", 0));
    }

    double value(Args check) {
        String of = check.text("of");
        return switch (check.text("metric")) {
            case "topic.records" -> stored(check, of).size();
            case "topic.partitions" -> session.ends().keySet().stream().filter(tp -> session.logical(tp.topic()).equals(of)).count();
            case "topic.partitionsUsed" -> stored(check, of).stream().map(Stored::partition).distinct().count();
            case "topic.duplicates" -> stored(check, of).size() - ids(stored(check, of)).size();
            case "topic.orphans" -> {
                Set<String> saved = session.database().rows().stream().map(LabDatabase.Row::eventId).collect(Collectors.toSet());
                yield ids(session.stored(of)).stream().filter(id -> !saved.contains(id)).count();
            }
            case "consumer.running" -> session.consumer(of).live() ? 1 : 0;
            case "consumer.partitions" -> session.consumer(of).partitions().size();
            case "consumer.processed" -> session.consumer(of).handled().stream().filter(item -> matches(check, item)).count();
            case "consumer.unprocessed" -> {
                Set<String> done = session.consumer(of).handled().stream().filter(item -> item.outcome().equals("OK"))
                        .map(Handled::eventId).collect(Collectors.toSet());
                yield ids(session.stored(check.text("topic"))).stream().filter(id -> !done.contains(id)).count();
            }
            case "consumer.revoked" -> session.consumer(of).revokedPartitions();
            case "group.running" -> members(of).stream().filter(LabConsumer::live).count();
            case "group.idle" -> members(of).stream()
                    .filter(item -> item.live() && item.joined() && item.partitions().isEmpty()).count();
            case "group.processed" -> processed(check, of).stream().map(Handled::eventId).distinct().count();
            case "group.repeats" -> processed(check, of).size()
                    - processed(check, of).stream().map(item -> item.topic() + item.eventId()).distinct().count();
            case "group.unprocessed" -> unresolved(check, of, true);
            case "group.unhandled" -> unresolved(check, of, false);
            case "group.outOfOrder" -> outOfOrder(processed(check, of));
            case "group.finishedMs" -> finished(of, check.text("key"));
            case "group.lag" -> lag(of, check.text("topic"));
            case "db.rows" -> rows(check).size();
            case "db.duplicates" -> rows(check).size() - rows(check).stream().map(row -> row.service() + row.eventId()).distinct().count();
            case "db.sum" -> rows(check).stream().mapToInt(LabDatabase.Row::amount).sum();
            case "db.missing" -> {
                Set<String> saved = rows(check).stream().map(LabDatabase.Row::eventId).collect(Collectors.toSet());
                yield ids(session.stored(check.text("topic"))).stream().filter(id -> !saved.contains(id)).count();
            }
            case "db.unpublished" -> {
                Set<String> published = ids(session.stored(of));
                yield session.database().rows().stream()
                        .filter(row -> row.service().equals("orders") && !published.contains(row.eventId())).count();
            }
            case "send.acked" -> session.sent().stream().filter(item -> item.acked() && (of == null || of.equals(item.topic()))).count();
            case "send.failed" -> session.sent().stream().filter(item -> !item.acked() && (of == null || of.equals(item.topic()))).count();
            case "send.lostSilently" -> {
                Set<String> present = ids(session.stored(of));
                yield session.sent().stream().filter(item -> item.acked() && item.topic().equals(of)
                        && !present.contains(item.eventId())).count();
            }
            case "producer.requests" -> session.producer(of).metric("request-total");
            case "producer.batchSize" -> session.producer(of).metric("batch-size-avg");
            case "producer.compression" -> Math.round(100 * session.producer(of).metric("compression-rate-avg"));
            case "service.received" -> session.service(of).received().stream()
                    .filter(order -> !check.has("key") || check.text("key").equals(order)).count();
            case "fact.count" -> session.factCount(of, check.text("actor"));
            case "action.used" -> session.used(of);
            default -> throw new IllegalArgumentException("Неизвестная метрика: " + check.text("metric"));
        };
    }

    private List<Stored> stored(Args check, String topic) {
        return session.stored(topic).stream()
                .filter(item -> !check.has("key") || check.text("key").equals(item.key()))
                .filter(item -> !check.has("type") || check.text("type").equals(item.event().type())).toList();
    }

    private static Set<String> ids(List<Stored> records) {
        return records.stream().map(item -> item.event().id()).collect(Collectors.toCollection(TreeSet::new));
    }

    private List<LabConsumer> members(String group) {
        return session.consumers().values().stream().filter(item -> item.def.group().equals(group)).toList();
    }

    private static boolean matches(Args check, Handled item) {
        return item.outcome().equals("OK") && (!check.has("key") || check.text("key").equals(item.key()))
                && (!check.has("type") || check.text("type").equals(item.type()));
    }

    private List<Handled> processed(Args check, String group) {
        return members(group).stream().flatMap(item -> item.handled().stream()).filter(item -> matches(check, item))
                .sorted(Comparator.comparingLong(Handled::atMs)).toList();
    }

    private long unresolved(Args check, String group, boolean onlySuccess) {
        Set<String> done = members(group).stream().flatMap(item -> item.handled().stream())
                .filter(item -> !onlySuccess || item.outcome().equals("OK") || item.outcome().equals("DUPLICATE"))
                .map(Handled::eventId).collect(Collectors.toSet());
        return ids(session.stored(check.text("topic"))).stream().filter(id -> !done.contains(id)).count();
    }

    private static int outOfOrder(List<Handled> items) {
        Map<String, Integer> highest = new HashMap<>();
        Set<String> seen = new HashSet<>();
        int violations = 0;
        for (Handled item : items) {
            if (!seen.add(item.eventId())) continue;
            Integer previous = highest.get(item.key());
            if (previous != null && item.seq() < previous) violations++;
            highest.merge(String.valueOf(item.key()), item.seq(), Math::max);
        }
        return violations;
    }

    private double finished(String group, String key) {
        return processed(new Args(Map.of("key", key)), group).stream().mapToLong(Handled::atMs)
                .filter(at -> at >= session.lastActionAt()).map(at -> at - session.lastActionAt()).max().orElse(Integer.MAX_VALUE);
    }

    long lag(String group, String topic) {
        Set<String> topics = members(group).stream().flatMap(item -> item.def.topics().stream()).collect(Collectors.toSet());
        Map<org.apache.kafka.common.TopicPartition, Long> done = session.committed().getOrDefault(group, Map.of());
        return session.ends().entrySet().stream()
                .filter(entry -> topics.contains(session.logical(entry.getKey().topic())))
                .filter(entry -> topic == null || topic.equals(session.logical(entry.getKey().topic())))
                .mapToLong(entry -> Math.max(0, entry.getValue()
                        - done.getOrDefault(entry.getKey(), session.begins().getOrDefault(entry.getKey(), 0L)))).sum();
    }

    private List<LabDatabase.Row> rows(Args check) {
        return session.database().rows().stream()
                .filter(row -> !check.has("of") || check.text("of").equals(row.service()))
                .filter(row -> !check.has("key") || check.text("key").equals(row.key()))
                .filter(row -> !check.has("type") || check.text("type").equals(row.type())).toList();
    }
}
