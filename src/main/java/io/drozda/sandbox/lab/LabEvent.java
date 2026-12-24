package io.drozda.sandbox.lab;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * A business event. Labs write it as one line: {@code "order-42 PAID 100 poison"}.
 * A dash means "no key"; flags are {@code poison}, {@code flaky=N}.
 */
public record LabEvent(String id, String key, int seq, String type, int amount, boolean poison, int flaky,
        Map<String, Object> payload) {

    private static final ObjectMapper JSON = new ObjectMapper();

    static LabEvent parse(String line, String id, int seq) {
        String[] parts = line.trim().split("\\s+");
        int amount = 0;
        boolean poison = false;
        int flaky = 0;
        for (int i = 2; i < parts.length; i++) {
            if (parts[i].equals("poison")) poison = true;
            else if (parts[i].startsWith("flaky=")) flaky = Integer.parseInt(parts[i].substring(6));
            else amount = Integer.parseInt(parts[i]);
        }
        return new LabEvent(id, parts[0].equals("-") ? null : parts[0], seq, parts[1], amount, poison, flaky, Map.of());
    }

    LabEvent withType(String nextId, String nextType) {
        Map<String, Object> carried = new LinkedHashMap<>(payload);
        carried.keySet().removeAll(List.of("poison", "flaky"));
        return new LabEvent(nextId, key, seq, nextType, amount, false, 0, carried);
    }

    String toJson() {
        Map<String, Object> body = new LinkedHashMap<>(payload);
        body.put("id", id);
        body.put("key", key);
        body.put("seq", seq);
        body.put("type", type);
        body.put("amount", amount);
        if (poison) body.put("poison", true);
        if (flaky > 0) body.put("flaky", flaky);
        try {
            return JSON.writeValueAsString(body);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException(exception);
        }
    }

    @SuppressWarnings("unchecked")
    static LabEvent fromJson(String json) throws JsonProcessingException {
        Map<String, Object> body = JSON.readValue(json, Map.class);
        return new LabEvent((String) body.get("id"), (String) body.get("key"), number(body.get("seq")),
                String.valueOf(body.get("type")), number(body.get("amount")),
                Boolean.TRUE.equals(body.get("poison")), number(body.get("flaky")), body);
    }

    /** What a stored record means to a reader, including tombstones. */
    static LabEvent read(ConsumerRecord<String, String> record) throws JsonProcessingException {
        if (record.value() != null) return fromJson(record.value());
        return new LabEvent("tombstone-" + record.partition() + "-" + record.offset(), record.key(), 0, "TOMBSTONE", 0, false, 0, Map.of());
    }

    private static int number(Object value) {
        return value instanceof Number number ? number.intValue() : 0;
    }
}
