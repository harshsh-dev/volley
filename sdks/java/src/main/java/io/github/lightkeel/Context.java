package io.github.lightkeel;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.ConnectException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** What a handler gets for one execution. */
public final class Context {
    /**
     * Kept back from an outgoing call's timeout, so that the call fails before the attempt does
     * and the handler can still report why.
     */
    public static final Duration CALL_MARGIN = Duration.ofMillis(50);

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
    private volatile boolean timedOut;
    /** When the attempt times out, on {@link System#nanoTime}; only if {@link #limited}. */
    private final long deadline;
    private final boolean limited;
    /**
     * The lease is only known to be held up to this, after the last answered heartbeat.
     * Measured here, the orchestrator's lease started a little earlier: the worker stops
     * with a tenth of it left, so that the two never overlap.
     */
    private volatile long heldUntil;
    /** The handler stopped without an outcome: its retry need not wait for the lease. */
    private volatile boolean abandoned;
    private HttpClient calls;
    /** The thread running the handler, to interrupt when the attempt has to stop. */
    private Thread runner;

    Context(Client client, JsonNode leased) {
        this(client, leased, null);
    }

    Context(Client client, JsonNode leased, HttpClient calls) {
        long received = System.nanoTime();
        this.client = client;
        this.leased = leased;
        this.calls = calls;
        this.limited = leased.hasNonNull("deadline_in_ms");
        this.deadline = received + TimeUnit.MILLISECONDS.toNanos(leased.path("deadline_in_ms").asLong());
        this.heldUntil = received + fenceNanos();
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

    /**
     * The task was cancelled, the lease was lost or the attempt timed out: a long handler should
     * stop.
     */
    public boolean cancelled() {
        return stop.getCount() == 0 || timedOut();
    }

    /**
     * The attempt has passed its deadline: its {@code timeout_ms}, or the end of its {@code
     * max_duration_ms}. The worker then interrupts the handler's thread. The orchestrator records the
     * timeout, so an exception that the handler throws from then on is not reported.
     */
    public boolean timedOut() {
        return timedOut || (limited && System.nanoTime() - deadline >= 0);
    }

    /** When this attempt times out, as near as this machine's clock tells; empty without a limit. */
    public Optional<Instant> deadline() {
        return remaining().map(left -> Instant.now().plus(left));
    }

    /** Time left until the attempt times out, never negative; empty without a limit. */
    public Optional<Duration> remaining() {
        if (!limited) {
            return Optional.empty();
        }
        return Optional.of(Duration.ofNanos(Math.max(deadline - System.nanoTime(), 0)));
    }

    /**
     * The timeout to give an outgoing call that would take {@code own} on its own: never longer than
     * the time left, less {@link #CALL_MARGIN}, so that the call ends before the attempt does.
     *
     * @throws NoTimeLeftException when less than the margin is left: then make no call
     */
    public Duration timeoutFor(Duration own) {
        Optional<Duration> left = remaining();
        if (left.isEmpty()) {
            return own;
        }
        Duration usable = left.get().minus(CALL_MARGIN);
        if (usable.isNegative() || usable.isZero()) {
            throw new NoTimeLeftException(
                    "not enough time left in the attempt for the call: " + left.get().toMillis() + " ms");
        }
        return own.compareTo(usable) < 0 ? own : usable;
    }

    /**
     * Sends a request with a timeout of at most {@code timeout}, cut to the time left in the
     * attempt (see {@link #timeoutFor}), on the worker's {@link Worker#httpClient} and never on the
     * client that talks to the orchestrator. A timeout or a failure to connect says so, with the
     * request's method and address.
     */
    public <T> HttpResponse<T> send(HttpRequest.Builder request, Duration timeout, HttpResponse.BodyHandler<T> body)
            throws IOException, InterruptedException {
        Duration limit = timeoutFor(timeout);
        HttpRequest built = request.timeout(limit).build();
        String target = built.method() + " " + built.uri();
        try {
            return httpClient().send(built, body);
        } catch (HttpTimeoutException e) {
            HttpTimeoutException out = new HttpTimeoutException(
                    target + ": timed out after " + limit.toMillis() + " ms");
            out.initCause(e);
            throw out;
        } catch (ConnectException e) {
            ConnectException out = new ConnectException(target + ": could not connect: " + e.getMessage());
            out.initCause(e);
            throw out;
        }
    }

    private synchronized HttpClient httpClient() {
        if (calls == null) {
            calls = HttpClient.newHttpClient();
        }
        return calls;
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
     * Makes a call to an outside system at most once for one business occurrence: {@code resource}
     * names the system ({@code "payments"}), {@code key} the occurrence ({@code "order-123:2027-01"}),
     * the same for every attempt and every task that is about it.
     *
     * <pre>{@code
     * EffectResult paid = ctx.effect("payments", "order-" + order, call -> {
     *     HttpResponse<String> resp = call.send(request, Duration.ofSeconds(10), BodyHandlers.ofString());
     *     return resp.statusCode() < 300 ? Decided.confirmed(resp.body()) : Decided.rejected(resp.statusCode());
     * });
     * }</pre>
     *
     * <p>The call is recorded before {@code fn} runs. {@code fn} calls {@link EffectCall#sending}
     * (or uses {@link EffectCall#send}) right before the request goes out.
     *
     * <ul>
     *   <li>An exception before {@code sending()} leaves the call not sent: the retry calls again.
     *   <li>After {@code sending()}, an exception, a deadline or a crash leaves the outcome unknown,
     *       and it is never called again by itself. The execution then waits, holding no worker,
     *       until the outcome is known: the resource's verifier looks it up (a queue configured
     *       with {@code verifies}), or, with none, someone decides it with {@link
     *       Client#reconcile}. This throws {@link SleepingException}: let it pass. Then the
     *       handler runs again from the start, without using up an attempt. Every later attempt
     *       or task for the same occurrence waits the same way.
     *   <li>Once confirmed or rejected, {@code fn} is not run again: later attempts and tasks get
     *       the saved result.
     * </ul>
     *
     * <p>While another execution may be sending the same occurrence, this throws an {@link
     * ApiException} ({@code effect_busy}), which is retried.
     */
    public EffectResult effect(String resource, String key, EffectFunction fn) throws Exception {
        ObjectNode body = client.mapper.createObjectNode().put("resource", resource).put("key", key);
        JsonNode begun;
        try {
            begun = post("effects", body);
        } catch (OrchestratorException e) {
            if (e.leaseLost()) {
                throw new LeaseLostException();
            }
            if (e.rejected() && !(e instanceof ApiException a && a.code().equals("effect_busy"))) {
                throw new FatalException("effect " + resource + "/" + key + ": " + e.getMessage(), e);
            }
            throw e;
        }
        if (!begun.path("call").asBoolean()) {
            String state = begun.path("state").asText();
            if (state.equals(EffectResult.CONFIRMED) || state.equals(EffectResult.REJECTED)) {
                return new EffectResult(state, begun.path("outcome"));
            }
            return waitForOutcome(resource, key,
                    "sent by task " + begun.path("task_id").asText() + " with no known outcome");
        }
        EffectCall call = new EffectCall(this, resource, key);
        Decided decided;
        try {
            decided = fn.call(call);
        } catch (LeaseLostException e) {
            throw e;
        } catch (Exception e) {
            if (!call.sent) {
                throw e;
            }
            if (!call.notSent) {
                return waitForOutcome(resource, key, e.toString());
            }
            recordEffect(resource, key, "not_sent", null);
            throw e;
        }
        if (decided == null) {
            throw new FatalException("the function gave no outcome: return Decided.confirmed, rejected or notSent");
        }
        if (decided.state.equals("not_sent")) {
            if (call.sent) {
                recordEffect(resource, key, "not_sent", null);
            }
            throw new IllegalStateException("effect " + resource + "/" + key + " was not sent; the next attempt sends it");
        }
        JsonNode value = Json.write(client.mapper, decided.value, "the outcome of effect " + resource + "/" + key);
        recordEffect(resource, key, decided.state, value);
        return new EffectResult(decided.state, value);
    }

    /**
     * Saves the outcome. Tried a few times: without it the entry stays sent_unknown, which is safe
     * but needs someone to look at it.
     */
    private void recordEffect(String resource, String key, String state, JsonNode value) {
        ObjectNode body = client.mapper.createObjectNode()
                .put("resource", resource)
                .put("key", key)
                .put("state", state);
        if (value != null) {
            body.set("outcome", value);
        }
        long backoff = 100;
        for (int tries = 1; ; tries++) {
            try {
                post("effects/outcome", body);
                return;
            } catch (OrchestratorException e) {
                if (e.rejected() || tries == 5) {
                    System.getLogger("lightkeel").log(System.Logger.Level.WARNING,
                            "could not record the outcome of " + resource + "/" + key + "; it stays sent_unknown: " + e.getMessage());
                    return;
                }
            }
            Client.sleep(backoff);
            backoff *= 2;
        }
    }

    /**
     * The outcome of the call is unknown: the execution waits until it is known, holding no
     * worker, and the handler runs again from the start. Throws {@link SleepingException} while
     * it waits.
     */
    private EffectResult waitForOutcome(String resource, String key, String why) {
        ObjectNode body = client.mapper.createObjectNode().put("resource", resource).put("key", key);
        JsonNode ack;
        try {
            ack = post("effects/await", body);
        } catch (OrchestratorException e) {
            if (e.leaseLost()) {
                throw new LeaseLostException();
            }
            if (e.rejected()) {
                throw unknownEffect(resource, key, why + "; " + e.getMessage(), e);
            }
            throw e;
        }
        if (ack.path("waiting").asBoolean()) {
            if (ack.path("needs_reconciliation").asBoolean()) {
                System.getLogger("lightkeel").log(System.Logger.Level.WARNING,
                        "the outcome of " + resource + "/" + key + " is unknown (" + why + "): the task waits for reconcile");
            }
            lose();
            throw new SleepingException();
        }
        String state = ack.path("state").asText();
        if (state.equals(EffectResult.CONFIRMED) || state.equals(EffectResult.REJECTED)) {
            return new EffectResult(state, ack.path("outcome"));
        }
        if (state.equals("not_sent")) {
            throw new IllegalStateException(
                    "effect " + resource + "/" + key + " did not take effect; the next attempt sends it");
        }
        throw unknownEffect(resource, key, why, null);
    }

    private static FatalException unknownEffect(String resource, String key, String why, Throwable cause) {
        return new FatalException("effect " + resource + "/" + key + " may have gone out, with no known outcome ("
                + why + "); it is not sent again until its outcome is known", cause);
    }

    com.fasterxml.jackson.databind.ObjectMapper mapper() {
        return client.mapper;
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

    void timeOut() {
        timedOut = true;
        stop.countDown();
    }

    boolean limited() {
        return limited;
    }

    /** Nanoseconds until the deadline; only if {@link #limited}. */
    long nanosToDeadline() {
        return deadline - System.nanoTime();
    }

    long heldUntil() {
        return heldUntil;
    }

    void held(long sentAt) {
        heldUntil = sentAt + fenceNanos();
    }

    private long fenceNanos() {
        return TimeUnit.MILLISECONDS.toNanos(leased.path("lease_ms").asLong()) / 10 * 9;
    }

    boolean abandoned() {
        return abandoned;
    }

    void abandon() {
        abandoned = true;
    }

    synchronized void bind(Thread thread) {
        runner = thread;
    }

    /** Stops interrupting the handler's thread, and clears an interrupt that is still pending. */
    synchronized void unbind() {
        runner = null;
        Thread.interrupted();
    }

    synchronized void interruptHandler() {
        if (runner != null) {
            runner.interrupt();
        }
    }

    void cancel() {
        stop.countDown();
    }

    /**
     * Reports that a call to the downstream {@code resource} went through, for its circuit breaker.
     * See {@link #downstreamFailed}.
     */
    public void downstreamOk(String resource) {
        reportDownstream(resource, true);
    }

    /**
     * Reports that a call to the downstream {@code resource} failed: an error or a timeout of the
     * other system, not a bad request of this one. When too many of a resource's calls fail, its
     * circuit opens and its tasks wait, using up no attempts, until a probe goes through. A failed
     * report is logged, not thrown.
     */
    public void downstreamFailed(String resource) {
        reportDownstream(resource, false);
    }

    private void reportDownstream(String resource, boolean ok) {
        ObjectNode body = client.mapper.createObjectNode().put("resource", resource).put("ok", ok);
        try {
            JsonNode ack = post("downstream", body);
            if (!ok && "open".equals(ack.path("circuit").asText())) {
                System.getLogger("lightkeel").log(System.Logger.Level.WARNING,
                        "the circuit of " + resource + " is open");
            }
        } catch (RuntimeException e) {
            System.getLogger("lightkeel").log(System.Logger.Level.WARNING,
                    "reporting a call to " + resource + " failed: " + e.getMessage());
        }
    }

    JsonNode post(String action, ObjectNode body) {
        body.set("lease_token", leased.path("lease_token"));
        return client.call("POST", "/v1/tasks/" + id() + "/" + action, body, traceparent());
    }
}
