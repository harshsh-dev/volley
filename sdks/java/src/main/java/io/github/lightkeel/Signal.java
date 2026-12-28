package io.github.lightkeel;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Optional;

/** A signal a task took, see {@link Context#awaitSignal}. */
public final class Signal {
    private final JsonNode json;
    private final ObjectMapper mapper;

    private Signal(JsonNode json, ObjectMapper mapper) {
        this.json = json;
        this.mapper = mapper;
    }

    /** Chosen by the sender. */
    public String id() {
        return json.path("id").asText();
    }

    public String name() {
        return json.path("name").asText();
    }

    /** What the signal carries. */
    public <T> T payload(Class<T> type) {
        return Json.read(mapper, json.path("payload"), type, "payload of signal " + id());
    }

    /** When the orchestrator took it, in ms since the Unix epoch. */
    public long sentAtMs() {
        return json.path("sent_at_ms").asLong();
    }

    @Override
    public String toString() {
        return json.toString();
    }

    /**
     * What a checkpoint recorded by a wait for a signal holds: the signal, or an empty Optional for
     * a timeout. Null for a sub-block's output or a sleep's.
     */
    static Optional<Signal> outcome(JsonNode output, ObjectMapper mapper) {
        if (output == null || !output.isObject() || output.size() != 1) {
            return null;
        }
        JsonNode signal = output.get("signal");
        if (signal != null) {
            boolean complete = signal.isObject()
                    && signal.path("id").isTextual()
                    && signal.path("name").isTextual()
                    && signal.path("sent_at_ms").canConvertToLong();
            return complete ? Optional.of(new Signal(signal, mapper)) : null;
        }
        return output.path("timed_out").isBoolean() && output.path("timed_out").booleanValue()
                ? Optional.empty()
                : null;
    }
}
