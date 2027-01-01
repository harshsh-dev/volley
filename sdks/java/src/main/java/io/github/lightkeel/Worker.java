package io.github.lightkeel;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.lang.System.Logger.Level;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Takes tasks of one queue and runs them in threads. It asks only for as many tasks as it has free
 * threads, and keeps their leases while they run.
 *
 * <pre>{@code
 * Worker worker = new Worker(client, "orders")
 *         .on("load", ctx -> orders.load(ctx.input("orderId")))
 *         .on("price", ctx -> pricing.price(ctx.result("load", Order.class)))
 *         .start();
 * }</pre>
 */
public final class Worker implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(Worker.class.getName());

    private final Client client;
    private final String queue;
    private final Map<String, Handler> handlers = new ConcurrentHashMap<>();
    private int concurrency = 50;
    private String id = "java-" + ProcessHandle.current().pid();
    private Duration pollWait = Duration.ofSeconds(20);
    private Duration drainTimeout = Duration.ofSeconds(30);
    private HttpClient calls;

    private Semaphore slots;
    private ExecutorService threads;
    private ScheduledExecutorService heartbeats;
    private Thread poller;
    private final CountDownLatch stopping = new CountDownLatch(1);
    private volatile CompletableFuture<HttpResponse<byte[]>> polling;

    public Worker(Client client, String queue) {
        this.client = Objects.requireNonNull(client);
        this.queue = Objects.requireNonNull(queue);
    }

    /**
     * Registers the handler of a block. Tasks without a plan go to the handler with the queue's
     * name.
     */
    public Worker on(String name, Handler handler) {
        handlers.put(name, handler);
        return this;
    }

    /** How many executions run at once. Default 50. */
    public Worker concurrency(int value) {
        concurrency = Math.max(1, value);
        return this;
    }

    /** Shows in the server's logs. */
    public Worker id(String value) {
        id = value;
        return this;
    }

    /** How long one request waits for work. Default 20 s, at most 30 s. */
    public Worker pollWait(Duration value) {
        pollWait = value;
        return this;
    }

    /** How long {@link #close} waits for running work. Default 30 s. */
    public Worker drainTimeout(Duration value) {
        drainTimeout = value;
        return this;
    }

    /**
     * The client that {@link Context#send} uses, for example with TLS settings of your own. A plain
     * one by default; never the client that talks to the orchestrator.
     */
    public Worker httpClient(HttpClient value) {
        calls = value;
        return this;
    }

    /** Works in the background until {@link #close}. Keeps the program running. */
    public synchronized Worker start() {
        if (poller != null) {
            throw new IllegalStateException("the worker was already started");
        }
        slots = new Semaphore(concurrency);
        threads = Executors.newCachedThreadPool(r -> new Thread(r, "lightkeel-" + queue));
        heartbeats = Executors.newScheduledThreadPool(4, r -> {
            Thread t = new Thread(r, "lightkeel-heartbeat-" + queue);
            t.setDaemon(true);
            return t;
        });
        ((java.util.concurrent.ScheduledThreadPoolExecutor) heartbeats).setRemoveOnCancelPolicy(true);
        poller = new Thread(this::poll, "lightkeel-poll-" + queue);
        poller.start();
        return this;
    }

    /** Works until the program is asked to end (SIGTERM, Ctrl-C), then finishes what is running. */
    public void run() throws InterruptedException {
        start();
        Runtime.getRuntime().addShutdownHook(new Thread(this::close));
        poller.join();
    }

    /**
     * Takes no more tasks and waits for the running ones, up to the drain timeout. Those that are
     * not finished then are interrupted, and retried once their lease ends.
     */
    @Override
    public synchronized void close() {
        stopping.countDown();
        CompletableFuture<?> waiting = polling;
        if (waiting != null) {
            waiting.cancel(true);
        }
        if (poller == null) {
            return;
        }
        long end = System.nanoTime() + drainTimeout.toNanos();
        try {
            poller.join(Math.max(1, drainTimeout.toMillis()));
            threads.shutdown();
            if (!threads.awaitTermination(end - System.nanoTime(), TimeUnit.NANOSECONDS)) {
                LOG.log(Level.WARNING, "some tasks did not finish in time; they are retried once their lease ends");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        heartbeats.shutdownNow();
        threads.shutdownNow();
    }

    private boolean stopped() {
        return stopping.getCount() == 0;
    }

    private void poll() {
        long backoff = 200;
        while (!stopped()) {
            try {
                // Only this thread takes slots, so at least this many stay free.
                if (!slots.tryAcquire(1, TimeUnit.SECONDS)) {
                    continue;
                }
                slots.release();
                JsonNode tasks = take(Math.min(slots.availablePermits(), 64));
                backoff = 200;
                for (JsonNode leased : tasks) {
                    slots.acquire();
                    threads.execute(() -> {
                        try {
                            execute(new Context(client, leased, calls));
                        } catch (Throwable e) {
                            LOG.log(Level.ERROR, "unexpected error; the task is retried once its lease ends", e);
                        } finally {
                            slots.release();
                        }
                    });
                }
            } catch (InterruptedException e) {
                return;
            } catch (Exception e) {
                if (stopped()) {
                    return;
                }
                LOG.log(Level.WARNING, "poll failed, trying again in " + backoff + " ms: " + e);
                try {
                    stopping.await(backoff, TimeUnit.MILLISECONDS);
                } catch (InterruptedException i) {
                    return;
                }
                backoff = Math.min(backoff * 2, 10_000);
            }
        }
    }

    private JsonNode take(int max) throws Exception {
        ObjectNode body = client.mapper.createObjectNode()
                .put("queue", queue)
                .put("worker_id", id)
                .put("max_tasks", max)
                .put("wait_ms", pollWait.toMillis());
        int at = client.current();
        polling = client.http().sendAsync(
                client.request(at, "POST", "/v1/workers/poll", body, null), BodyHandlers.ofByteArray());
        if (stopped()) {
            polling.cancel(true); // close() came before there was something to cancel
        }
        try {
            return client.read(polling.get()).path("tasks");
        } catch (ExecutionException e) {
            if (e.getCause() instanceof IOException) {
                client.failedAt(at); // try the next address
            }
            throw e;
        } catch (ApiException e) {
            if (e.code().equals("not_leader")) {
                client.failedAt(at);
            }
            throw e;
        }
    }

    private void execute(Context ctx) {
        long every = Math.min(Math.max(ctx.leaseMs() / 3, 100), 3_600_000);
        ScheduledFuture<?> beat = heartbeats.scheduleWithFixedDelay(
                () -> heartbeat(ctx), every, every, TimeUnit.MILLISECONDS);
        // Checks that a heartbeat was answered within the lease, separately from the heartbeats,
        // which can hang on a call that does not come back.
        ScheduledFuture<?> fence = heartbeats.scheduleWithFixedDelay(
                () -> fence(ctx), ctx.leaseMs(), Math.max(every / 4, 25), TimeUnit.MILLISECONDS);
        ScheduledFuture<?> deadline = ctx.limited()
                ? heartbeats.schedule(() -> timeOut(ctx), Math.max(ctx.nanosToDeadline(), 0), TimeUnit.NANOSECONDS)
                : null;
        try {
            ObjectNode outcome = outcome(ctx);
            if (outcome != null) {
                report(ctx, outcome);
            }
        } finally {
            beat.cancel(false);
            fence.cancel(false);
            if (deadline != null) {
                deadline.cancel(false);
            }
        }
        if (ctx.abandoned()) {
            stopped(ctx);
        }
    }

    /**
     * Tells the orchestrator that this attempt has stopped without an outcome. Best effort: when
     * it cannot be reached, the attempt counts as stopped once its lease has run out.
     */
    private static void stopped(Context ctx) {
        try {
            ctx.post("stopped", com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode());
        } catch (RuntimeException e) {
            LOG.log(Level.DEBUG, "could not say " + ctx.id() + " stopped; its lease runs out instead: " + e.getMessage());
        }
    }

    private static void timeOut(Context ctx) {
        LOG.log(Level.WARNING, ctx.id() + " reached its deadline; stopping it");
        ctx.timeOut();
        ctx.interruptHandler();
    }

    private static void fence(Context ctx) {
        if (!ctx.lost() && System.nanoTime() - ctx.heldUntil() >= 0) {
            LOG.log(Level.WARNING, "no heartbeat of " + ctx.id()
                    + " answered within the lease; stopping it, as another worker may have it");
            ctx.lose();
            ctx.interruptHandler();
        }
    }

    private static void heartbeat(Context ctx) {
        if (ctx.lost()) {
            return;
        }
        try {
            ObjectNode body = com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode();
            long sent = System.nanoTime();
            JsonNode ack = ctx.post("heartbeat", body);
            ctx.held(sent);
            if (ack.path("cancel_requested").asBoolean()) {
                ctx.cancel();
            }
        } catch (OrchestratorException e) {
            if (e.leaseLost()) {
                ctx.lose();
                ctx.interruptHandler();
            } else {
                LOG.log(Level.WARNING, "heartbeat of " + ctx.id() + " failed: " + e.getMessage());
            }
        } catch (RuntimeException e) {
            // An exception that got out would end the heartbeats of this task.
            LOG.log(Level.WARNING, "heartbeat of " + ctx.id() + " failed", e);
        }
    }

    /** Null if the lease was lost: nobody waits for the outcome then. */
    private ObjectNode outcome(Context ctx) {
        ObjectMapper mapper = client.mapper;
        String name = ctx.block() == null ? ctx.queue() : ctx.block();
        try {
            Handler handler = handlers.get(name);
            if (handler == null) {
                throw new IllegalStateException("this worker has no handler for \"" + name + "\"");
            }
            Object value;
            ctx.bind(Thread.currentThread());
            try {
                value = handler.handle(ctx);
            } finally {
                ctx.unbind();
            }
            JsonNode result = Json.write(mapper, value, "the result of " + name);
            return mapper.createObjectNode().put("status", "success").set("result", result);
        } catch (SleepingException e) {
            LOG.log(Level.DEBUG, name + " sleeps (task " + ctx.taskId() + "); the worker is free");
            return null;
        } catch (LeaseLostException e) {
            ctx.abandon();
            return null;
        } catch (Throwable e) {
            if (ctx.lost()) {
                ctx.abandon();
                return null;
            }
            if (ctx.timedOut()) {
                LOG.log(Level.WARNING, name + " timed out (task " + ctx.taskId() + ", attempt " + ctx.attempt() + "): " + e);
                ctx.abandon();
                return null;
            }
            boolean fatal = e instanceof FatalException;
            LOG.log(Level.WARNING, name + " failed (task " + ctx.taskId() + ", attempt " + ctx.attempt() + ")", e);
            String error = fatal && e.getMessage() != null ? e.getMessage() : e.toString();
            return failure(error, !fatal);
        }
    }

    private ObjectNode failure(String error, boolean retryable) {
        return client.mapper.createObjectNode()
                .put("status", "failure")
                // The orchestrator cannot store NUL characters.
                .put("error", error.replace('\0', '\uFFFD'))
                .put("retryable", retryable);
    }

    /** Finished work must not be lost to a short outage: tries as long as the lease can be held. */
    private void report(Context ctx, ObjectNode outcome) {
        long start = System.nanoTime();
        long backoff = 100;
        boolean refused = false;
        while (!ctx.lost()) {
            try {
                ObjectNode body = client.mapper.createObjectNode();
                body.set("outcome", outcome);
                ctx.post("complete", body);
                return;
            } catch (OrchestratorException e) {
                if (e.leaseLost()) {
                    // It timed out meanwhile, say: the handler has stopped all the same.
                    ctx.abandon();
                    return;
                }
                if (e.rejected()) {
                    LOG.log(Level.WARNING, "the orchestrator refused the outcome: " + e.getMessage());
                    if (refused) {
                        return;
                    }
                    refused = true;
                    outcome = failure("outcome refused: " + e.getMessage(), outcome.path("retryable").asBoolean());
                    continue;
                }
                long spent = (System.nanoTime() - start) / 1_000_000;
                if (spent + backoff >= ctx.leaseMs() || Thread.currentThread().isInterrupted()) {
                    LOG.log(Level.WARNING, "could not report; the task is retried once its lease ends: " + e.getMessage());
                    return;
                }
            }
            Client.sleep(backoff);
            backoff = Math.min(backoff * 2, 2000);
        }
        // The lease was lost before the outcome got through: the attempt has stopped.
        ctx.abandon();
    }
}
