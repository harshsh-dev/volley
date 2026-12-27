package io.github.harshshdev.volley;

/** Runs one execution. What it returns is written as JSON by Jackson. */
@FunctionalInterface
public interface Handler {
    Object handle(Context ctx) throws Exception;
}
