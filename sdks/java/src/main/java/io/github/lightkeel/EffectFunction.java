package io.github.lightkeel;

/** Makes a call to an outside system, and says what came of it. See {@link Context#effect}. */
@FunctionalInterface
public interface EffectFunction {
    Decided call(EffectCall call) throws Exception;
}
