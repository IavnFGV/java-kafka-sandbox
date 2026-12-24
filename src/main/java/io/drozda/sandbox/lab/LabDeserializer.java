package io.drozda.sandbox.lab;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;

/** Throwing mode behaves like a bare JsonDeserializer; tolerant mode hands bad bytes to error handling. */
record LabDeserializer(boolean throwing) implements Deserializer<String> {

    @Override
    public String deserialize(String topic, byte[] data) {
        if (data == null) return null;
        String text = new String(data, StandardCharsets.UTF_8);
        if (throwing && !text.startsWith("{")) throw new SerializationException("not a JSON object");
        return text;
    }
}
