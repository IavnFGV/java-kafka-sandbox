package io.drozda.sandbox.lab;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import jakarta.annotation.PreDestroy;

/** Owns running sessions and turns them into what the browser shows. Solutions never leave without a request. */
@Service
public class LabService {

    private static final int MAX_SESSIONS = 4;
    private static final int SHOWN_RECORDS = 40;
    private static final long IDLE_LIMIT_MS = TimeUnit.MINUTES.toMillis(20);

    private final LabCatalog catalog;
    private final BlockLibrary blocks;
    private final String bootstrap;
    private final Map<String, LabSession> sessions = new ConcurrentHashMap<>();
    private final ScheduledExecutorService janitor = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "lab-janitor");
        thread.setDaemon(true);
        return thread;
    });

    public LabService(LabCatalog catalog, BlockLibrary blocks, @Value("${spring.kafka.bootstrap-servers}") String bootstrap) {
        this.catalog = catalog;
        this.blocks = blocks;
        this.bootstrap = bootstrap.split(",")[0].trim();
        janitor.scheduleWithFixedDelay(this::closeIdle, 1, 1, TimeUnit.MINUTES);
    }

    public LabSession open(String labId) {
        LabDefinition lab = catalog.lab(labId);
        synchronized (this) {
            while (sessions.size() >= MAX_SESSIONS) {
                sessions.values().stream().max(Comparator.comparingLong(LabSession::idleMs)).ifPresent(old -> close(old.id));
            }
        }
        LabSession session = new LabSession(UUID.randomUUID().toString().substring(0, 8), lab, bootstrap, blocks);
        sessions.put(session.id, session);
        session.begin();
        return session;
    }

    public LabSession session(String id) {
        LabSession session = sessions.get(id);
        if (session == null) throw new IllegalArgumentException("Сессия закрыта. Начни задачу заново");
        session.touch();
        return session;
    }

    public void close(String id) {
        LabSession session = sessions.remove(id);
        if (session != null) janitor.execute(session::close);
    }

    private void closeIdle() {
        sessions.values().stream().filter(session -> session.idleMs() > IDLE_LIMIT_MS).forEach(session -> close(session.id));
    }

    @PreDestroy
    void shutdown() {
        janitor.shutdown();
        sessions.values().parallelStream().forEach(LabSession::close);
    }

    public Map<String, Object> describe(LabDefinition lab) {
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("id", lab.id());
        view.put("order", lab.order());
        view.put("title", lab.title());
        view.put("backlog", lab.backlog());
        view.put("replaces", lab.replaces());
        view.put("problem", lab.problem());
        view.put("task", lab.task());
        view.put("limits", lab.limits());
        view.put("steps", lab.steps().stream().map(LabDefinition.Step::title).toList());
        if (lab.prediction() != null) {
            view.put("prediction", Map.of("question", lab.prediction().question(), "options", lab.prediction().options()));
        }
        return view;
    }

    public Map<String, Object> view(LabSession session, long after) {
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("id", session.id);
        view.put("labId", session.lab.id());
        view.put("ready", session.ready());
        view.put("running", session.running());
        view.put("facts", session.factsAfter(after));
        view.put("topics", session.lab.world().topics().stream().map(topic -> topic(session, topic)).toList());
        view.put("producers", session.producers().values().stream().map(item -> values("id", item.def.id(),
                "title", item.def.title(), "settings", item.settings(), "cut", item.link.isDown())).toList());
        view.put("consumers", session.consumers().values().stream().map(item -> consumer(session, item)).toList());
        if (session.lab.world().database()) view.put("database", database(session));
        view.put("actions", session.lab.actions().stream().map(action -> values("id", action.id(), "label", action.label(),
                "why", action.why(), "ask", action.ask(), "used", session.used(action.id()),
                "left", action.uses() == null ? null : Math.max(0, action.uses() - session.used(action.id())))).toList());
        view.put("goals", session.lab.goals().stream().map(goal -> values("id", goal.id(), "text", goal.text(),
                "met", session.achieved().contains(goal.id()))).toList());
        view.put("prediction", prediction(session));
        if (!session.lab.steps().isEmpty()) {
            view.put("stepIndex", session.stepIndex());
            view.put("step", session.step() == null ? null : step(session, session.step()));
            view.put("files", files(session));
            view.put("services", session.services().values().stream().map(item -> values("id", item.def.id(),
                    "title", item.def.title(), "hung", item.hung(), "received", item.received())).toList());
        }
        boolean solved = session.solved();
        view.put("solved", solved);
        if (solved) {
            view.put("debrief", session.lab.debrief());
            view.put("interview", session.lab.interview());
            view.put("code", session.lab.code());
        }
        return view;
    }

    /** Three levels of help: a question, what is still missing, and the implementation. */
    public Map<String, Object> hint(LabSession session, String level) {
        LabDefinition.Hint hint = session.hint();
        if (hint == null) throw new IllegalStateException("Задача уже пройдена");
        if (!session.lab.steps().isEmpty()) {
            return switch (level) {
                case "ask" -> Map.of("text", hint.ask());
                case "missing" -> Map.of("text", hint.missing());
                case "show" -> Map.of("text", hint.show());
                default -> throw new IllegalArgumentException("Такой подсказки нет");
            };
        }
        return switch (level) {
            case "ask" -> Map.of("text", hint.ask());
            case "missing" -> Map.of("text", hint.missing(), "unmet", session.lab.goals().stream()
                    .filter(goal -> !session.achieved().contains(goal.id())).map(LabDefinition.Goal::text).toList());
            case "show" -> Map.of("text", hint.show(), "code", session.lab.code(), "moves", session.lab.solution().stream()
                    .map(move -> moveLabel(session.lab, move)).toList());
            default -> throw new IllegalArgumentException("Такой подсказки нет");
        };
    }

    private static String moveLabel(LabDefinition lab, LabDefinition.Move move) {
        LabDefinition.ActionDef action = lab.actions().stream().filter(item -> item.id().equals(move.action())).findFirst().orElseThrow();
        List<String> chosen = new ArrayList<>();
        action.ask().forEach(ask -> ask.options().stream()
                .filter(option -> option.value().equals(move.with().get(ask.param()))).forEach(option -> chosen.add(option.label())));
        return action.label() + (chosen.isEmpty() ? "" : ": " + String.join(", ", chosen));
    }

    /** The right answer and the explanation are sent only after the experiment has finished. */
    private static Map<String, Object> step(LabSession session, LabDefinition.Step step) {
        String choice = session.stepChoice();
        boolean finished = choice != null && session.running() == null;
        boolean proved = finished && session.stepProved();
        boolean correct = step.answer().equals(choice);
        return values("id", step.id(), "title", step.title(), "story", step.story(), "question", step.question(),
                "decision", step.retry(), "experiment", step.action() != null, "show", step.show(),
                "options", step.options().stream().map(option -> values("value", option.value(), "label", option.label())).toList(),
                "choice", choice, "finished", finished, "proved", proved, "passed", session.stepPassed(),
                "tried", finished && runs(step, choice), "correct", proved ? correct : null,
                "reply", proved ? LabSession.option(step, choice).reply() : null,
                "explain", session.stepPassed() ? step.explain() : null);
    }

    /** Files grow step by step: earlier changes become plain lines, only the current step is highlighted. */
    private static List<Map<String, Object>> files(LabSession session) {
        Map<String, List<ConfigFile.Line>> files = new LinkedHashMap<>();
        List<LabDefinition.Step> steps = session.lab.steps();
        for (LabDefinition.Step past : steps.subList(0, session.stepIndex())) {
            past.files().forEach(file -> files.put(file.name(), settled(file)));
            past.after().forEach(file -> files.put(file.name(), settled(file)));
        }
        java.util.Set<String> changed = new java.util.LinkedHashSet<>();
        LabDefinition.Step step = session.step();
        if (step != null) {
            List<ConfigFile> current = new ArrayList<>(step.files());
            if (session.stepPassed()) current.addAll(step.after());
            else if (session.stepChoice() != null && session.running() == null && session.stepProved()) {
                current.addAll(LabSession.option(step, session.stepChoice()).files());
            }
            current.forEach(file -> {
                files.put(file.name(), file.lines());
                changed.add(file.name());
            });
        }
        return files.entrySet().stream().map(file -> values("name", file.getKey(), "changed", changed.contains(file.getKey()),
                "lines", file.getValue())).toList();
    }

    private static List<ConfigFile.Line> settled(ConfigFile file) {
        return file.lines().stream().filter(line -> !line.change().equals("-"))
                .map(line -> new ConfigFile.Line("=", line.text(), line.about())).toList();
    }

    private static boolean runs(LabDefinition.Step step, String choice) {
        String own = LabSession.option(step, choice).action();
        String action = own == null ? step.action() : own;
        return action != null && !action.equals("none");
    }

    private Map<String, Object> prediction(LabSession session) {
        if (session.prediction() == null) return null;
        LabDefinition.Prediction prediction = session.lab.prediction();
        boolean tried = session.solved() || session.running() == null && new Metrics(session).all(prediction.after());
        return values("choice", session.prediction(),
                "correct", tried ? prediction.answer().equals(session.prediction()) : null, "why", tried ? prediction.why() : null);
    }

    private Map<String, Object> topic(LabSession session, LabDefinition.TopicDef topic) {
        List<LabSession.Stored> stored = session.stored(topic.id());
        List<Map<String, Object>> partitions = session.ends().keySet().stream()
                .filter(tp -> session.logical(tp.topic()).equals(topic.id())).sorted(Comparator.comparingInt(TopicPartition::partition))
                .map(tp -> {
                    List<LabSession.Stored> records = stored.stream().filter(item -> item.partition() == tp.partition()).toList();
                    Map<String, Long> bookmarks = new LinkedHashMap<>();
                    session.committed().forEach((group, offsets) -> {
                        if (offsets.containsKey(tp)) bookmarks.put(group, offsets.get(tp));
                    });
                    return values("number", tp.partition(), "begin", session.begins().get(tp), "end", session.ends().get(tp),
                            "count", records.size(), "committed", bookmarks,
                            "records", records.stream().skip(Math.max(0, records.size() - SHOWN_RECORDS))
                                    .map(item -> values("offset", item.offset(), "key", item.key(), "id", item.event().id(),
                                            "type", item.event().type(), "bad", item.event().poison(), "moved", item.retried())).toList());
                }).toList();
        return values("id", topic.id(), "config", topic.config(), "partitions", partitions);
    }

    private Map<String, Object> consumer(LabSession session, LabConsumer item) {
        List<LabConsumer.Handled> handled = item.handled();
        return values("id", item.def.id(), "title", item.def.title(), "group", item.def.group(), "topics", item.def.topics(),
                "status", item.status(), "joined", item.joined(), "settings", item.settings(),
                "partitions", item.partitions().stream().map(tp -> session.logical(tp.topic()) + "/P" + tp.partition()).sorted().toList(),
                "processed", handled.stream().filter(record -> record.outcome().equals("OK")).count(),
                "recent", handled.stream().skip(Math.max(0, handled.size() - 6))
                        .map(record -> values("key", record.key(), "type", record.type(), "outcome", record.outcome())).toList());
    }

    private Map<String, Object> database(LabSession session) {
        List<LabDatabase.Row> rows = session.database().rows();
        return values("available", session.database().available(), "count", rows.size(),
                "rows", rows.stream().skip(Math.max(0, rows.size() - SHOWN_RECORDS)).toList(),
                "outbox", session.database().outbox().stream().map(row -> values("key", row.event().key(),
                        "type", row.event().type(), "sent", row.sent())).toList());
    }

    private static Map<String, Object> values(Object... pairs) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) result.put((String) pairs[i], pairs[i + 1]);
        return result;
    }
}
