package io.github.lightkeel;

/**
 * Thrown by {@link Context#timeoutFor} and {@link Context#send} when too little of the attempt is
 * left for an outgoing call: the call is not made. It is retried like any other exception.
 */
public final class NoTimeLeftException extends RuntimeException {
    NoTimeLeftException(String message) {
        super(message);
    }
}
