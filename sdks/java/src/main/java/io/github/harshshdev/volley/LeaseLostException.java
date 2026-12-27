package io.github.harshshdev.volley;

/** Another worker may run this execution now. Let it pass through the handler. */
public class LeaseLostException extends RuntimeException {
    LeaseLostException() {
        this("lease lost");
    }

    LeaseLostException(String message) {
        super(message);
    }
}
