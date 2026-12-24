package io.drozda.sandbox.lab;

import java.util.List;
import java.util.Map;

/** Typed access to block arguments that came from YAML or from the learner's choice. */
public record Args(Map<String, Object> values) {

    public Args {
        values = values == null ? Map.of() : values;
    }

    public boolean has(String name) {
        return values.get(name) != null;
    }

    public String text(String name) {
        return text(name, null);
    }

    public String text(String name, String fallback) {
        Object value = values.get(name);
        return value == null ? fallback : String.valueOf(value);
    }

    public int number(String name, int fallback) {
        return has(name) ? Integer.parseInt(text(name)) : fallback;
    }

    public boolean flag(String name, boolean fallback) {
        return has(name) ? Boolean.parseBoolean(text(name)) : fallback;
    }

    public List<String> list(String name) {
        Object value = values.get(name);
        if (value == null) return List.of();
        return value instanceof List<?> list ? list.stream().map(String::valueOf).toList() : List.of(text(name));
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> map(String name) {
        Object value = values.get(name);
        return value == null ? Map.of() : (Map<String, Object>) value;
    }
}
