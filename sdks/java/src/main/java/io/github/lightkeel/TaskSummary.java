package io.github.lightkeel;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

/** A task as {@link Client#tasks} lists it, kept for days after the task is removed. */
public final class TaskSummary {
    private final JsonNode json;

    TaskSummary(JsonNode json) {
        this.json = json;
    }

    public String id() {
        return json.path("id").asText();
    }

    public String queue() {
        return json.path("queue").asText();
    }

    /** queued, running, retry_wait, sleeping, waiting, succeeded, failed, cancelled or expired. */
    public String state() {
        return json.path("state").asText();
    }

    public int attempt() {
        return json.path("attempt").asInt();
    }

    public int maxAttempts() {
        return json.path("max_attempts").asInt();
    }

    public int priority() {
        return json.path("priority").asInt();
    }

    /** True for a task with a plan. */
    public boolean graph() {
        return json.path("graph").asBoolean(false);
    }

    /** Empty without labels. */
    public Map<String, String> labels() {
        return labelsOf(json);
    }

    /** Null without one. */
    public String idempotencyKey() {
        return json.path("idempotency_key").asText(null);
    }

    /** In ms since the Unix epoch. */
    public long createdAtMs() {
        return json.path("created_at_ms").asLong();
    }

    /** In ms since the Unix epoch; null until it finishes. */
    public Long finishedAtMs() {
        JsonNode at = json.get("finished_at_ms");
        return at == null || at.isNull() ? null : at.asLong();
    }

    /** Null if there was none. */
    public String error() {
        return json.path("error").asText(null);
    }

    public JsonNode json() {
        return json;
    }

    @Override
    public String toString() {
        return json.toString();
    }

    static Map<String, String> labelsOf(JsonNode task) {
        Map<String, String> out = new TreeMap<>();
        task.path("labels").properties().forEach(e -> out.put(e.getKey(), e.getValue().asText()));
        return Collections.unmodifiableMap(out);
    }
}
