package io.drozda.sandbox.lab;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A lab described as data. The engine knows blocks; a lab only names the world, the actions a learner
 * may take, the goals and the hints. Loaded from {@code resources/labs/*.yml}.
 */
public record LabDefinition(
        String id,
        int order,
        String title,
        List<Integer> backlog,
        String replaces,
        String problem,
        String task,
        World world,
        Prediction prediction,
        List<ActionDef> actions,
        List<Goal> goals,
        List<Hint> hints,
        String code,
        List<Move> solution,
        List<Trap> traps,
        String debrief,
        String interview,
        String limits
) {
    public LabDefinition {
        backlog = orEmpty(backlog);
        actions = orEmpty(actions);
        goals = orEmpty(goals);
        hints = orEmpty(hints);
        solution = orEmpty(solution);
        traps = orEmpty(traps);
    }

    public record World(List<TopicDef> topics, List<ProducerDef> producers, List<ConsumerDef> consumers,
            boolean database, List<Map<String, Map<String, Object>>> setup) {
        public World {
            topics = orEmpty(topics);
            producers = orEmpty(producers);
            consumers = orEmpty(consumers);
            setup = orEmpty(setup);
        }
    }

    public record TopicDef(String id, int partitions, Map<String, String> config) {
        public TopicDef {
            partitions = partitions == 0 ? 1 : partitions;
            config = config == null ? Map.of() : Map.copyOf(config);
        }
    }

    public record ProducerDef(String id, String title, Map<String, Object> config) {
        public ProducerDef {
            config = config == null ? Map.of() : Map.copyOf(config);
        }
    }

    public record ConsumerDef(String id, String title, String group, List<String> topics,
            Map<String, Object> config, Map<String, Object> behavior) {
        public ConsumerDef {
            topics = orEmpty(topics);
            config = config == null ? Map.of() : Map.copyOf(config);
            behavior = behavior == null ? Map.of() : new LinkedHashMap<>(behavior);
        }
    }

    /** One permitted action. {@code run} is a list of blocks, {@code ask} are values the learner picks. */
    public record ActionDef(String id, String label, String why, Integer uses, List<Ask> ask,
            List<Map<String, Map<String, Object>>> run) {
        public ActionDef {
            ask = orEmpty(ask);
            run = orEmpty(run);
        }
    }

    /** A value picked by the learner and substituted for <code>${param}</code> in the action's blocks. */
    public record Ask(String param, String label, List<Option> options) {
        public Ask {
            options = orEmpty(options);
        }
    }

    public record Option(String value, String label) {
    }

    /** {@code once} keeps a goal achieved after the world moves on. */
    public record Goal(String id, String text, boolean once, List<Map<String, Object>> check) {
        public Goal {
            check = orEmpty(check);
        }
    }

    /** The first hint whose {@code when} holds for the current world is the one shown. */
    public record Hint(List<Map<String, Object>> when, String ask, String missing, String show) {
        public Hint {
            when = orEmpty(when);
        }
    }

    /** The answer opens once {@code after} holds, so it never precedes the experiment that proves it. */
    public record Prediction(String question, List<Option> options, String answer, String why, List<Map<String, Object>> after) {
        public Prediction {
            after = orEmpty(after);
            options = orEmpty(options);
        }
    }

    public record Move(String action, Map<String, String> with) {
        public Move {
            with = with == null ? Map.of() : Map.copyOf(with);
        }
    }

    /** A plausible wrong path. Tests prove it leaves the lab unsolved. */
    public record Trap(String why, List<Move> moves) {
        public Trap {
            moves = orEmpty(moves);
        }
    }

    static <T> List<T> orEmpty(List<T> list) {
        return list == null ? List.of() : List.copyOf(list);
    }
}
