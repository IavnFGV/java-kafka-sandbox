package io.drozda.sandbox.lab;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A settings file as the learner sees it. Each line of {@code text} starts with {@code "= "}, {@code "+ "} or
 * {@code "- "} (kept, added, removed); what the line influences follows after {@code " ## "}.
 * {@code of} names the client or topic whose real settings the file must match.
 */
public record ConfigFile(String name, String of, String text) {

    public record Line(String change, String text, String about) {
    }

    private static final Map<String, String> KAFKA_NAMES = Map.of("group-id", "group.id", "auto-offset-reset", "auto.offset.reset",
            "acks", "acks", "retention.ms", "retention.ms");

    List<Line> lines() {
        return text.lines().map(raw -> {
            String[] parts = raw.substring(2).split(" ## ", 2);
            return new Line(raw.substring(0, 1), parts[0].stripTrailing(), parts.length > 1 ? parts[1].trim() : null);
        }).toList();
    }

    /** Kafka settings written in the file, under the names Kafka itself uses. */
    Map<String, String> kafkaSettings() {
        Map<String, String> found = new LinkedHashMap<>();
        for (Line line : lines()) {
            String[] pair = line.text().trim().split(":\\s*", 2);
            if (!line.change().equals("-") && pair.length == 2 && KAFKA_NAMES.containsKey(pair[0])) {
                found.put(KAFKA_NAMES.get(pair[0]), pair[1]);
            }
        }
        return found;
    }
}
