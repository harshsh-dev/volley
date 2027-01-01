package io.github.lightkeel;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * What came of a call to an outside system: now, or in an earlier attempt or task.
 *
 * @param state {@link #CONFIRMED} or {@link #REJECTED}
 * @param value what was saved with it
 */
public record EffectResult(String state, JsonNode value) {
    public static final String CONFIRMED = "confirmed";
    public static final String REJECTED = "rejected";

    public boolean confirmed() {
        return CONFIRMED.equals(state);
    }
}
