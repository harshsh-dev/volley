package io.github.lightkeel;

/**
 * What a call to an outside system came to, as the handler tells it: {@link #confirmed},
 * {@link #rejected} or {@link #notSent}. See {@link Context#effect}.
 */
public final class Decided {
    final String state;
    final Object value;

    private Decided(String state, Object value) {
        this.state = state;
        this.value = value;
    }

    /** The outside system did it. {@code value} is saved and returned to later attempts. */
    public static Decided confirmed(Object value) {
        return new Decided(EffectResult.CONFIRMED, value);
    }

    /** The outside system refused it. Saved like a confirmation. */
    public static Decided rejected(Object value) {
        return new Decided(EffectResult.REJECTED, value);
    }

    /** Nothing went out after all (the connection failed, say): the next attempt calls again. */
    public static Decided notSent() {
        return new Decided("not_sent", null);
    }
}
