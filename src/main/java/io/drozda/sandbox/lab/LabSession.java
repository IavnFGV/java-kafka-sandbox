package io.drozda.sandbox.lab;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.serialization.StringDeserializer;

import com.fasterxml.jackson.core.JsonProcessingException;

/**
 * One run of a lab: its own topics, groups and clients on the real broker. Actions execute one at a time;
 * after each of them the session waits until the consumers settle and then checks the goals.
 */
public final class LabSession implements AutoCloseable {

    /** What the broker really stores. */
    record Stored(String topic, int partition, long offset, String key, LabEvent event, boolean retried) {
    }

    record Sent(String topic, String eventId, boolean acked, long tookMs) {
    }

    private static final int MAX_FACTS = 1500;
    private static final long SETTLE_LIMIT_MS = 18_000;

    final String id;
    final LabDefinition lab;
    final Admin admin;
    private final String bootstrap;
    private final BlockLibrary blocks;
    private final long startedAt = System.currentTimeMillis();
    private final LabDatabase database = new LabDatabase();
    private final Map<String, LabProducer> producers = new LinkedHashMap<>();
    private final Map<String, LabConsumer> consumers = new LinkedHashMap<>();
    private final Map<String, DirectService> services = new LinkedHashMap<>();
    private final List<LabFact> facts = new ArrayList<>();
    private final List<Sent> sent = new ArrayList<>();
    private final Map<String, Integer> used = new HashMap<>();
    private final Set<String> achieved = new LinkedHashSet<>();
    private final Map<String, Integer> sequenceByKey = new HashMap<>();
    private final ExecutorService actions = Executors.newSingleThreadExecutor(task -> {
        Thread thread = new Thread(task, "lab-actions");
        thread.setDaemon(true);
        return thread;
    });
    private final KafkaConsumer<String, String> observer;
    private volatile Map<TopicPartition, List<Stored>> log = Map.of();
    private volatile Map<TopicPartition, Long> begins = Map.of();
    private volatile Map<TopicPartition, Long> ends = Map.of();
    private volatile Map<String, Map<TopicPartition, Long>> committed = Map.of();
    private volatile String running;
    private volatile boolean ready;
    private volatile boolean closed;
    private volatile long lastTouched = System.currentTimeMillis();
    private volatile String prediction;
    private volatile long lastActionAt;
    private volatile int stepIndex;
    private volatile String stepChoice;
    private volatile boolean stepProved;
    private long factSequence;
    private int eventSequence;

    LabSession(String id, LabDefinition lab, String bootstrap, BlockLibrary blocks) {
        this.id = id;
        this.lab = lab;
        this.bootstrap = bootstrap;
        this.blocks = blocks;
        this.admin = Admin.create(Map.of("bootstrap.servers", bootstrap, "request.timeout.ms", 5000,
                "default.api.timeout.ms", 8000));
        this.observer = new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap, "enable.auto.commit", false,
                "auto.offset.reset", "earliest", "fetch.max.wait.ms", 50, "client.id", "lab-observer"),
                new StringDeserializer(), new LabDeserializer(false));
        lab.world().services().forEach(def -> services.put(def.id(), new DirectService(def)));
        lab.world().producers().forEach(def -> producers.put(def.id(), new LabProducer(this, def)));
        lab.world().consumers().forEach(def -> consumers.put(def.id(), new LabConsumer(this, def)));
    }

    /** Creates topics and replays the lab's setup; the learner sees the world only when this is done. */
    void begin() {
        submit("setup", () -> {
            List<NewTopic> topics = lab.world().topics().stream()
                    .map(topic -> new NewTopic(physical(topic.id()), topic.partitions(), (short) 1).configs(topic.config()))
                    .toList();
            if (!topics.isEmpty()) admin.createTopics(topics).all().get(10, TimeUnit.SECONDS);
            runBlocks(lab.world().setup(), Map.of());
            settle();
            ready = true;
        });
    }

    /** Guided labs: records the answer and runs the experiment that belongs to it. */
    synchronized void answer(String stepId, String value) {
        LabDefinition.Step step = step();
        if (step == null || !step.id().equals(stepId)) throw new IllegalStateException("Этот шаг уже пройден");
        if (!ready || running != null) throw new IllegalStateException("Подожди, опыт ещё идёт");
        if (stepChoice != null && (stepPassed() || !stepProved)) throw new IllegalStateException("Ответ уже дан");
        LabDefinition.StepOption option = option(step, value);
        stepChoice = value;
        stepProved = false;
        lastActionAt = elapsed();
        fact("ACTION", "ты", step.title() + ": " + option.label());
        String action = option.action() == null ? step.action() : option.action();
        if (action == null || action.equals("none")) {
            stepProved = true;
            return;
        }
        LabDefinition.ActionDef experiment = lab.actions().stream().filter(item -> item.id().equals(action)).findFirst().orElseThrow();
        used.merge(action, 1, Integer::sum);
        submit(action, () -> {
            runBlocks(experiment.run(), Map.of());
            settle();
        });
    }

    synchronized void nextStep(String stepId) {
        LabDefinition.Step step = step();
        if (step == null || !step.id().equals(stepId)) return;
        if (!stepPassed()) throw new IllegalStateException("Сначала ответь и посмотри, что получится");
        stepIndex++;
        stepChoice = null;
    }

    LabDefinition.Step step() {
        return stepIndex < lab.steps().size() ? lab.steps().get(stepIndex) : null;
    }

    static LabDefinition.StepOption option(LabDefinition.Step step, String value) {
        return step.options().stream().filter(item -> item.value().equals(value)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Такого варианта нет"));
    }

    int stepIndex() {
        return stepIndex;
    }

    String stepChoice() {
        return stepChoice;
    }

    /** False when Kafka did not do what the explanation promises, so the text must not be shown. */
    boolean stepProved() {
        return stepProved;
    }

    boolean stepPassed() {
        LabDefinition.Step step = step();
        return step != null && stepChoice != null && running == null && stepProved
                && (!step.retry() || step.answer().equals(stepChoice));
    }

    synchronized void act(String actionId, Map<String, String> choices) {
        if (!lab.steps().isEmpty()) throw new IllegalStateException("Эта задача проходится по шагам");
        LabDefinition.ActionDef action = lab.actions().stream().filter(item -> item.id().equals(actionId)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Действия «" + actionId + "» в этой задаче нет"));
        if (running != null) throw new IllegalStateException("Предыдущее действие ещё выполняется");
        if (action.uses() != null && used.getOrDefault(actionId, 0) >= action.uses()) {
            throw new IllegalStateException("Это действие уже использовано");
        }
        Map<String, String> values = new HashMap<>();
        for (LabDefinition.Ask ask : action.ask()) {
            String value = choices.get(ask.param());
            if (ask.options().stream().noneMatch(option -> option.value().equals(value))) {
                throw new IllegalArgumentException("Выбери значение: " + ask.label());
            }
            values.put(ask.param(), value);
        }
        used.merge(actionId, 1, Integer::sum);
        lastActionAt = elapsed();
        String chosen = action.ask().stream().map(ask -> ask.options().stream()
                .filter(option -> option.value().equals(values.get(ask.param()))).findFirst().orElseThrow().label())
                .collect(Collectors.joining(", "));
        fact("ACTION", "ты", action.label() + (chosen.isEmpty() ? "" : ": " + chosen));
        submit(actionId, () -> {
            runBlocks(action.run(), values);
            settle();
        });
    }

    private void submit(String name, Job job) {
        running = name;
        touch();
        actions.submit(() -> {
            try {
                job.run();
            } catch (Exception exception) {
                if (!closed) fact("ERROR", "Kafka", LabSession.explain(exception), "bad");
            } finally {
                if (!closed) {
                    refresh();
                    checkGoals();
                    if (stepChoice != null) {
                        LabDefinition.StepOption option = option(step(), stepChoice);
                        stepProved = new Metrics(this).all(option.check().isEmpty() ? step().check() : option.check());
                    }
                }
                running = null;
            }
        });
    }

    private interface Job {
        void run() throws Exception;
    }

    private void runBlocks(List<Map<String, Map<String, Object>>> steps, Map<String, String> values) throws Exception {
        for (Map<String, Map<String, Object>> step : steps) {
            for (Map.Entry<String, Map<String, Object>> entry : step.entrySet()) {
                if (closed) return;
                blocks.block(entry.getKey()).run(this, new Args(Templates.fill(entry.getValue(), values)));
            }
        }
    }

    /** Waits for real quiet: groups assigned, records handled. An endless retry counts as settled. */
    void settle() {
        long deadline = System.currentTimeMillis() + SETTLE_LIMIT_MS;
        int calm = 0;
        long steadySince = elapsed();
        while (!closed && System.currentTimeMillis() < deadline) {
            refresh();
            checkGoals();
            calm = assigned() && consumers.values().stream().filter(LabConsumer::live).allMatch(item -> item.caughtUp(ends))
                    ? calm + 1 : 0;
            if (calm >= 3) return;
            long lastFact;
            synchronized (facts) {
                lastFact = facts.isEmpty() ? 0 : facts.get(facts.size() - 1).atMs();
            }
            // Silence counts only from the moment the groups are assembled: a slow join is silent too.
            if (!assigned() || consumers.values().stream().anyMatch(LabConsumer::working)) steadySince = elapsed();
            if (elapsed() - Math.max(steadySince, lastFact) > 3500) return;
            pause(200);
        }
    }

    private boolean assigned() {
        Map<String, List<LabConsumer>> groups = consumers.values().stream().filter(LabConsumer::live)
                .collect(Collectors.groupingBy(item -> item.def.group()));
        return groups.values().stream().allMatch(members -> {
            Set<TopicPartition> owned = members.stream().flatMap(item -> item.partitions().stream()).collect(Collectors.toSet());
            Set<TopicPartition> expected = ends.keySet().stream()
                    .filter(tp -> members.stream().anyMatch(item -> item.def.topics().contains(logical(tp.topic()))))
                    .collect(Collectors.toSet());
            return members.stream().allMatch(LabConsumer::joined) && owned.containsAll(expected);
        });
    }

    /** Re-reads topics from the broker, so compaction, trimming and duplicates are shown as they are. */
    synchronized void refresh() {
        if (closed) return;
        try {
            List<TopicPartition> partitions = new ArrayList<>();
            var descriptions = admin.describeTopics(lab.world().topics().stream().map(topic -> physical(topic.id())).toList())
                    .allTopicNames().get(5, TimeUnit.SECONDS);
            descriptions.forEach((name, description) -> description.partitions()
                    .forEach(partition -> partitions.add(new TopicPartition(name, partition.partition()))));
            Map<TopicPartition, Long> newBegins = observer.beginningOffsets(partitions);
            Map<TopicPartition, Long> newEnds = observer.endOffsets(partitions);
            boolean compacted = lab.world().topics().stream()
                    .anyMatch(topic -> topic.config().getOrDefault("cleanup.policy", "").contains("compact"));
            if (compacted || !newEnds.equals(ends) || !newBegins.equals(begins)) {
                log = read(partitions, newEnds);
                begins = newBegins;
                ends = newEnds;
            }
            Map<String, Map<TopicPartition, Long>> offsets = new TreeMap<>();
            for (String group : consumers.values().stream().map(item -> item.def.group()).distinct().toList()) {
                Map<TopicPartition, Long> positions = new HashMap<>();
                Map<TopicPartition, OffsetAndMetadata> found = admin.listConsumerGroupOffsets(scoped(group))
                        .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
                found.forEach((tp, offset) -> { if (offset != null) positions.put(tp, offset.offset()); });
                offsets.put(group, positions);
            }
            committed = offsets;
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } catch (UnknownTopicOrPartitionException justCreated) {
            // The broker has accepted the topic but its leader is not serving yet; the next refresh will see it.
        } catch (Exception exception) {
            if (exception.getCause() instanceof UnknownTopicOrPartitionException) return;
            if (!closed) fact("ERROR", "Kafka", "не удалось прочитать состояние: " + explain(exception), "bad");
        }
    }

    private Map<TopicPartition, List<Stored>> read(List<TopicPartition> partitions, Map<TopicPartition, Long> until) {
        Map<TopicPartition, List<Stored>> result = new HashMap<>();
        partitions.forEach(tp -> result.put(tp, new ArrayList<>()));
        observer.assign(partitions);
        observer.seekToBeginning(partitions);
        long deadline = System.currentTimeMillis() + 3000;
        while (System.currentTimeMillis() < deadline
                && partitions.stream().anyMatch(tp -> observer.position(tp) < until.get(tp))) {
            for (ConsumerRecord<String, String> record : observer.poll(Duration.ofMillis(100))) {
                LabEvent event;
                try {
                    event = LabEvent.read(record);
                } catch (JsonProcessingException exception) {
                    event = new LabEvent(rawId(record.partition(), record.offset()), record.key(), 0, "НЕ JSON", 0, false, 0, Map.of());
                }
                result.get(new TopicPartition(record.topic(), record.partition())).add(new Stored(logical(record.topic()),
                        record.partition(), record.offset(), record.key(), event,
                        record.headers().lastHeader("lab-error") != null));
            }
        }
        return result;
    }

    private synchronized void checkGoals() {
        Metrics metrics = new Metrics(this);
        for (LabDefinition.Goal goal : lab.goals()) {
            boolean met = metrics.all(goal.check());
            if (met && achieved.add(goal.id())) fact("GOAL", "цель", goal.text(), "good");
            else if (!met && !goal.once()) achieved.remove(goal.id());
        }
    }

    LabDefinition.Hint hint() {
        if (!lab.steps().isEmpty()) return step() == null ? null : step().hint();
        Metrics metrics = new Metrics(this);
        return lab.hints().stream().filter(item -> metrics.all(item.when())).findFirst().orElse(null);
    }

    boolean solved() {
        if (!lab.steps().isEmpty()) return stepIndex == lab.steps().size();
        return ready && running == null && achieved.size() == lab.goals().size();
    }

    // --- Services for blocks, clients and metrics ---

    void fact(String type, String actor, String text) {
        fact(type, actor, text, "info");
    }

    void fact(String type, String actor, String text, String level) {
        if (closed) return;
        synchronized (facts) {
            facts.add(new LabFact(++factSequence, elapsed(), type, actor, text, level));
            if (facts.size() > MAX_FACTS) facts.remove(0);
        }
    }

    List<LabFact> factsAfter(long sequence) {
        synchronized (facts) {
            return facts.stream().filter(fact -> fact.seq() > sequence).toList();
        }
    }

    long factCount(String type, String actor) {
        synchronized (facts) {
            return facts.stream().filter(fact -> fact.type().equals(type) && (actor == null || actor.equals(fact.actor()))).count();
        }
    }

    synchronized LabEvent nextEvent(String line, Map<String, Object> payload) {
        LabEvent parsed = LabEvent.parse(line, "e" + (++eventSequence), 0);
        int seq = sequenceByKey.merge(String.valueOf(parsed.key()), 1, Integer::sum);
        return new LabEvent(parsed.id(), parsed.key(), seq, parsed.type(), parsed.amount(), parsed.poison(), parsed.flaky(), payload);
    }

    void recordSent(Sent result) {
        synchronized (sent) {
            sent.add(result);
        }
    }

    List<Sent> sent() {
        synchronized (sent) {
            return List.copyOf(sent);
        }
    }

    List<Stored> stored(String topic) {
        return log.entrySet().stream().filter(entry -> logical(entry.getKey().topic()).equals(topic))
                .sorted(java.util.Comparator.comparingInt(entry -> entry.getKey().partition()))
                .flatMap(entry -> entry.getValue().stream()).toList();
    }

    LabProducer producer(String name) {
        return require(producers.get(name), "продюсер", name);
    }

    LabConsumer consumer(String name) {
        return require(consumers.get(name), "консьюмер", name);
    }

    DirectService service(String name) {
        return require(services.get(name), "сервис", name);
    }

    Map<String, DirectService> services() {
        return services;
    }

    private static <T> T require(T value, String kind, String name) {
        if (value == null) throw new IllegalArgumentException("Нет такого: " + kind + " " + name);
        return value;
    }

    Map<String, LabProducer> producers() {
        return producers;
    }

    Map<String, LabConsumer> consumers() {
        return consumers;
    }

    LabDatabase database() {
        return database;
    }

    Map<TopicPartition, Long> ends() {
        return ends;
    }

    Map<TopicPartition, Long> begins() {
        return begins;
    }

    Map<String, Map<TopicPartition, Long>> committed() {
        return committed;
    }

    int used(String action) {
        return used.getOrDefault(action, 0);
    }

    Set<String> achieved() {
        synchronized (this) {
            return Set.copyOf(achieved);
        }
    }

    long lastActionAt() {
        return lastActionAt;
    }

    String running() {
        return running;
    }

    boolean ready() {
        return ready;
    }

    void predict(String choice) {
        if (lab.prediction() == null || prediction != null) return;
        if (lab.prediction().options().stream().noneMatch(option -> option.value().equals(choice))) {
            throw new IllegalArgumentException("Такого варианта нет");
        }
        prediction = choice;
    }

    String prediction() {
        return prediction;
    }

    void touch() {
        lastTouched = System.currentTimeMillis();
    }

    long idleMs() {
        return System.currentTimeMillis() - lastTouched;
    }

    long elapsed() {
        return System.currentTimeMillis() - startedAt;
    }

    String scoped(String name) {
        return "lab-" + id + "-" + name;
    }

    String physical(String topic) {
        return scoped(topic);
    }

    String logical(String physical) {
        String prefix = "lab-" + id + "-";
        return physical.startsWith(prefix) ? physical.substring(prefix.length()) : physical;
    }

    static String rawId(int partition, long offset) {
        return "raw-" + partition + "-" + offset;
    }

    NetworkLink newLink(String owner) {
        return new NetworkLink(bootstrap, () -> fact("ACK_LOST", "сеть",
                "брокер записал, но подтверждение для «" + owner + "» потерялось по дороге", "bad"),
                () -> fact("REQUEST_LOST", "сеть", "запись от «" + owner + "» не дошла до брокера", "bad"));
    }

    Map<String, Object> producerConfig(String client, Map<String, Object> custom, NetworkLink link) {
        Map<String, Object> config = new HashMap<>(Map.of("acks", "all", "linger.ms", 0, "delivery.timeout.ms", 6000,
                "request.timeout.ms", 1500, "max.block.ms", 4000, "retry.backoff.ms", 200, "metadata.max.age.ms", 3000));
        config.putAll(custom);
        config.put("client.id", client);
        config.put("bootstrap.servers", link.bootstrap());
        return config;
    }

    Map<String, Object> consumerConfig(LabDefinition.ConsumerDef def, Map<String, Object> custom, String commit, NetworkLink link) {
        Map<String, Object> config = new HashMap<>(Map.of("auto.offset.reset", "earliest", "session.timeout.ms", 6000,
                "heartbeat.interval.ms", 1000, "fetch.max.wait.ms", 100, "metadata.max.age.ms", 2000,
                "auto.commit.interval.ms", 500, "max.poll.records", 10));
        config.putAll(custom);
        config.put("enable.auto.commit", commit.equals("auto"));
        config.put("client.id", def.id());
        config.put("group.id", scoped(def.group()));
        config.put("bootstrap.servers", link.bootstrap());
        return config;
    }

    void pause(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    static String explain(Throwable exception) {
        Throwable cause = exception instanceof ExecutionException && exception.getCause() != null ? exception.getCause() : exception;
        return cause.getClass().getSimpleName() + (cause.getMessage() == null ? "" : ": " + cause.getMessage());
    }

    /** Leaves nothing behind on the broker: clients first, then the session's own topics and groups. */
    @Override
    public void close() {
        if (closed) return;
        closed = true;
        actions.shutdownNow();
        consumers.values().parallelStream().forEach(LabConsumer::dispose);
        producers.values().parallelStream().forEach(LabProducer::dispose);
        services.values().forEach(DirectService::dispose);
        try {
            actions.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
        synchronized (this) {
            observer.close(Duration.ofSeconds(1));
        }
        try {
            admin.deleteTopics(lab.world().topics().stream().map(topic -> physical(topic.id())).toList()).all().get(8, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // The broker may be gone; topics are named after the session and never reused.
        }
        try {
            admin.deleteConsumerGroups(consumers.values().stream().map(item -> scoped(item.def.group())).distinct().toList())
                    .all().get(5, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // A crashed member keeps its group non-empty until the session timeout; the broker expires it later.
        }
        admin.close(Duration.ofSeconds(1));
    }
}
