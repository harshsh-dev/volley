package io.github.lightkeel;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** What a handler gets for one execution. */
public final class Context {
    /** A step whose result is saved. It gets a key that is the same on every attempt. */
    @FunctionalInterface
    public interface SubBlock<T> {
        T run(String idempotencyKey) throws Exception;
    }

    private final Client client;
    private final JsonNode leased;
    private final Map<String, JsonNode> saved = new HashMap<>();
    private final CountDownLatch stop = new CountDownLatch(1);
    private volatile boolean lost;

    Context(Client client, JsonNode leased) {
        this.client = client;
        this.leased = leased;
        for (JsonNode c : leased.path("checkpoints")) {
            saved.put(c.path("name").asText(), c.path("output"));
        }
    }

    /** Id of this execution, the same on every attempt. */
    public String id() {
        return leased.path("id").asText();
    }

    /** Id of the task this block belongs to, or of the task itself. */
    public String taskId() {
        return leased.path("parent_id").asText(id());
    }

    public String queue() {
        return leased.path("queue").asText();
    }

    /** Name of the block, or null for a task without a plan. */
    public String block() {
        return leased.path("block").asText(null);
    }

    /** 1 for the first try. */
    public int attempt() {
        return leased.path("attempt").asInt();
    }

    /** What the task was submitted with. */
    public <T> T input(Class<T> type) {
        return Json.read(client.mapper, inputNode(), type, "input");
    }

    /** One field of the input as text, or null. */
    public String input(String field) {
        return inputNode().path(field).asText(null);
    }

    private JsonNode inputNode() {
        return leased.path(block() == null ? "payload" : "task_payload");
    }

    /** The block's own payload, or the task's if it has no plan. */
    public <T> T payload(Class<T> type) {
        return Json.read(client.mapper, leased.path("payload"), type, "payload");
    }

    /** The result of an earlier block. */
    public <T> T result(String block, Class<T> type) {
        JsonNode result = leased.path("results").path(block);
        if (result.isMissingNode()) {
            throw new FatalException("block " + block + " has no result yet");
        }
        return Json.read(client.mapper, result, type, "result of " + block);
    }

    /** In a step of {@link TaskOptions#onFailure}: what went wrong. Else null. */
    public Failure failure() {
        return leased.hasNonNull("failure") ? new Failure(leased.path("failure"), client.mapper) : null;
    }

    /**
     * Grows with every attempt. Systems that remember the largest one they saw can refuse a worker
     * that was given up.
     */
    public long fencingToken() {
        return leased.path("lease_token").asLong();
    }

    /** W3C trace of the submitter, or null. */
    public String traceparent() {
        return leased.path("trace_context").asText(null);
    }

    /** The task was cancelled or the lease was lost: a long handler should stop. */
    public boolean cancelled() {
        return stop.getCount() == 0;
    }

    /** Sleeps, but wakes up when the task is cancelled. Returns {@link #cancelled()}. */
    public boolean awaitCancelled(Duration time) throws InterruptedException {
        return stop.await(time.toNanos(), TimeUnit.NANOSECONDS);
    }

    /** The same on every attempt. Pass it to the system you call. */
    public String idempotencyKey(String name) {
        return id() + ":" + name;
    }

    /**
     * Runs a step whose result is saved before this returns. If an earlier attempt finished it, its
     * saved result is returned and {@code step} is not run.
     *
     * <p>The step gets {@link #idempotencyKey}, because it can run twice if the worker dies before
     * the result is saved. Sub-blocks of one execution run one after another.
     */
    public <T> T subBlock(String name, Class<T> type, SubBlock<T> step) throws Exception {
        if (!saved.containsKey(name)) {
            JsonNode output = Json.write(client.mapper, step.run(idempotencyKey(name)), "sub-block " + name);
            save(name, output);
            saved.put(name, output);
        }
        return Json.read(client.mapper, saved.get(name), type, "sub-block " + name);
    }

    /**
     * Sleeps durably, holding no worker: the orchestrator ends this attempt and runs the handler
     * again from the start once the time is up, also across restarts of the orchestrator or the
     * worker. Throws {@link SleepingException}; let it pass.
     *
     * <p>When the handler runs again this sleep is recorded under {@code name} and returns at once,
     * so put work that must not repeat before it into sub-blocks. Names are shared with sub-blocks.
     * A sleep does not use up an attempt, and the execution keeps its concurrency key while it
     * sleeps.
     */
    public void sleep(String name, Duration duration) {
        if (saved.containsKey(name)) {
            return;
        }
        ObjectNode body = client.mapper.createObjectNode()
                .put("name", name)
                .put("duration_ms", Math.max(1, duration.toMillis()));
        long backoff = 100;
        for (int attempt = 1; ; attempt++) {
            try {
                post("sleep", body);
                break;
            } catch (OrchestratorException e) {
                // Also a lost answer to an earlier try that did put it to sleep.
                if (e.leaseLost()) {
                    break;
                }
                if (e.rejected()) {
                    throw new FatalException("sleep " + name + " was refused: " + e.getMessage(), e);
                }
                if (attempt == 5 || Thread.currentThread().isInterrupted()) {
                    throw e;
                }
            }
            Client.sleep(backoff);
            backoff *= 2;
        }
        lose();
        throw new SleepingException();
    }

    /**
     * Waits for a signal named {@code signal}, sent to this task with {@link Client#signal}, for at
     * most {@code timeout}. Returns it, or an empty Optional if none came in time:
     *
     * <pre>{@code
     * Optional<Signal> got = ctx.awaitSignal("approval", "approve", Duration.ofDays(1));
     * if (got.isEmpty()) {
     *     return escalate();
     * }
     * ship(got.get().payload(Order.class));
     * }</pre>
     *
     * <p>A signal sent earlier is taken at once. Otherwise the orchestrator ends this attempt and
     * frees the worker, like {@link #sleep}: this throws {@link SleepingException}, let it pass. The
     * handler runs again from the start once a signal comes or the timeout passes, also across
     * restarts. The outcome is recorded under the step {@code name} (shared with sub-blocks and
     * sleeps), so when the handler runs again this returns it at once; each signal is delivered
     * once. The timeout counts from the first call. A task with a plan has one set of signals, for
     * all of its blocks.
     */
    public Optional<Signal> awaitSignal(String name, String signal, Duration timeout) {
        if (saved.containsKey(name)) {
            Optional<Signal> got = Signal.outcome(saved.get(name), client.mapper);
            if (got == null) {
                throw new FatalException(
                        "step " + name + " was recorded by a sub-block or sleep, not by a wait for a signal");
            }
            return got;
        }
        ObjectNode body = client.mapper.createObjectNode()
                .put("name", name)
                .put("signal", signal)
                .put("timeout_ms", Math.max(1, timeout.toMillis()));
        long backoff = 100;
        JsonNode ack;
        for (int attempt = 1; ; attempt++) {
            try {
                ack = post("await-signal", body);
                break;
            } catch (OrchestratorException e) {
                // Also a lost answer to an earlier try that started the wait.
                if (e.leaseLost()) {
                    lose();
                    throw new LeaseLostException();
                }
                if (e.rejected()) {
                    throw new FatalException("waiting for signal " + signal + " was refused: " + e.getMessage(), e);
                }
                if (attempt == 5 || Thread.currentThread().isInterrupted()) {
                    throw e;
                }
            }
            Client.sleep(backoff);
            backoff *= 2;
        }
        if (ack.path("waiting").asBoolean(false)) {
            lose();
            throw new SleepingException();
        }
        Optional<Signal> got = Signal.outcome(ack, client.mapper);
        if (got == null) {
            throw new OrchestratorException("waiting for signal " + signal + ": unexpected answer " + ack, null);
        }
        saved.put(name, ack);
        return got;
    }

    private void save(String name, JsonNode output) {
        ObjectNode body = client.mapper.createObjectNode().put("name", name);
        body.set("output", output);
        long backoff = 100;
        for (int attempt = 1; ; attempt++) {
            try {
                post("checkpoint", body);
                return;
            } catch (OrchestratorException e) {
                if (e.leaseLost()) {
                    lose();
                    throw new LeaseLostException();
                }
                if (e.rejected()) {
                    throw new FatalException("sub-block " + name + " was refused: " + e.getMessage(), e);
                }
                if (attempt == 5 || Thread.currentThread().isInterrupted()) {
                    throw e;
                }
            }
            Client.sleep(backoff);
            backoff *= 2;
        }
    }

    long leaseMs() {
        return leased.path("lease_ms").asLong();
    }

    boolean lost() {
        return lost;
    }

    void lose() {
        lost = true;
        stop.countDown();
    }

    void cancel() {
        stop.countDown();
    }

    JsonNode post(String action, ObjectNode body) {
        body.set("lease_token", leased.path("lease_token"));
        return client.call("POST", "/v1/tasks/" + id() + "/" + action, body, traceparent());
    }
}
