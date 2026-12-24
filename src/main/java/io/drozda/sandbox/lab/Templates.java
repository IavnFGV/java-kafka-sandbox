package io.drozda.sandbox.lab;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Replaces <code>${param}</code> with the learner's choice in nested YAML values. */
final class Templates {

    private Templates() {
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> fill(Map<String, Object> source, Map<String, String> values) {
        return source == null ? Map.of() : (Map<String, Object>) replace(source, values);
    }

    private static Object replace(Object node, Map<String, String> values) {
        if (node instanceof Map<?, ?> map) {
            Map<String, Object> result = new LinkedHashMap<>();
            map.forEach((key, value) -> result.put(String.valueOf(key), replace(value, values)));
            return result;
        }
        if (node instanceof List<?> list) return list.stream().map(item -> replace(item, values)).toList();
        if (node instanceof String text) {
            for (Map.Entry<String, String> value : values.entrySet()) {
                text = text.replace("${" + value.getKey() + "}", value.getValue());
            }
            return text;
        }
        return node;
    }
}
