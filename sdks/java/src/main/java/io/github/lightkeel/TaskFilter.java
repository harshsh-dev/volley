package io.github.lightkeel;

import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Which tasks {@link Client#tasks} lists; every filter set must match:
 * {@code new TaskFilter().queue("invoices").label("customer", "acme").states("failed")}.
 */
public final class TaskFilter {
    private String queue;
    private final List<String> states = new ArrayList<>();
    private final Map<String, String> labels = new TreeMap<>();
    private String idempotencyPrefix;
    private Long sinceMs;
    private Long untilMs;
    private String after;
    private Integer limit;

    public TaskFilter queue(String name) {
        queue = name;
        return this;
    }

    /** In any of these states: queued, running, retry_wait, sleeping, waiting, succeeded, ... */
    public TaskFilter states(String... any) {
        states.addAll(List.of(any));
        return this;
    }

    /** With this label; call again for more. */
    public TaskFilter label(String name, String value) {
        labels.put(name, value);
        return this;
    }

    /** With an idempotency key that starts with this. */
    public TaskFilter idempotencyPrefix(String prefix) {
        idempotencyPrefix = prefix;
        return this;
    }

    /** Created at or after this, in ms since the Unix epoch. */
    public TaskFilter sinceMs(long value) {
        sinceMs = value;
        return this;
    }

    /** Created before this, in ms since the Unix epoch. */
    public TaskFilter untilMs(long value) {
        untilMs = value;
        return this;
    }

    /** Continues after the previous page: its {@link TaskPage#next}. */
    public TaskFilter after(String next) {
        after = next;
        return this;
    }

    /** At most this many, 1 to 1,000; 100 if not set. */
    public TaskFilter limit(int value) {
        limit = value;
        return this;
    }

    List<Map.Entry<String, String>> params() {
        List<Map.Entry<String, String>> out = new ArrayList<>();
        if (queue != null) {
            out.add(new SimpleEntry<>("queue", queue));
        }
        if (!states.isEmpty()) {
            out.add(new SimpleEntry<>("state", String.join(",", states)));
        }
        labels.forEach((name, value) -> out.add(new SimpleEntry<>("label." + name, value)));
        if (idempotencyPrefix != null) {
            out.add(new SimpleEntry<>("idempotency_prefix", idempotencyPrefix));
        }
        if (sinceMs != null) {
            out.add(new SimpleEntry<>("since_ms", sinceMs.toString()));
        }
        if (untilMs != null) {
            out.add(new SimpleEntry<>("until_ms", untilMs.toString()));
        }
        if (after != null) {
            out.add(new SimpleEntry<>("after", after));
        }
        if (limit != null) {
            out.add(new SimpleEntry<>("limit", limit.toString()));
        }
        return out;
    }
}
