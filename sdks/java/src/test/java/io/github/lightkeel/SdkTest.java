package io.github.lightkeel;

import static io.github.lightkeel.Step.block;
import static io.github.lightkeel.Step.parallel;
import static io.github.lightkeel.Step.sequence;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/** Runs against a real orchestrator: ORCH_URL, and API_TOKEN if it has one. */
@EnabledIfEnvironmentVariable(named = "ORCH_URL", matches = ".+")
class SdkTest {
    record Item(int n) {}

    private final Client client = Client.fromEnv();
    private final String queue = "java-" + UUID.randomUUID();
    private final Worker worker = new Worker(client, queue).concurrency(16);

    @BeforeEach
    void configure() {
        client.configureQueue(queue, Map.of("retry_backoff_ms", 10, "lease_ms", 1000, "max_attempts", 3));
    }

    @AfterEach
    void stop() {
        worker.close();
    }

    @Test
    void batchSubmit() throws Exception {
        List<Integer> seen = new CopyOnWriteArrayList<>();
        CountDownLatch all = new CountDownLatch(1200);
        worker.on(queue, ctx -> {
            seen.add(ctx.payload(Integer.class));
            all.countDown();
            return null;
        }).start();
        List<NewTask> tasks = new java.util.ArrayList<>();
        for (int i = 0; i < 1201; i++) {
            tasks.add(NewTask.of(queue, i, new TaskOptions().concurrencyKey("k")));
        }
        tasks.set(600, NewTask.of(queue, 600, new TaskOptions().onFailure("undo"))); // no plan
        tasks.add(NewTask.of(queue, -1, new TaskOptions().idempotencyKey(queue + "-once")));
        tasks.add(NewTask.of(queue, -1, new TaskOptions().idempotencyKey(queue + "-once")));
        List<BatchResult> results = client.submitBatch(tasks);
        assertEquals(1203, results.size());
        assertFalse(results.get(600).ok());
        assertEquals(400, results.get(600).error().status());
        assertEquals(results.get(1201).task().id(), results.get(1202).task().id());
        assertTrue(results.get(1201).task().created());
        assertFalse(results.get(1202).task().created());
        assertTrue(all.await(20, TimeUnit.SECONDS), "ran " + seen.size());
        List<Integer> keyed = seen.stream().filter(n -> n >= 0).toList();
        for (int k = 1; k < keyed.size(); k++) {
            assertTrue(keyed.get(k - 1) < keyed.get(k), "key order: " + keyed);
        }
    }

    @Test
    void planPassesInputPayloadAndResults() {
        worker.on("a", ctx -> new Item(ctx.input(Item.class).n() + 1))
                .on("b", ctx -> ctx.result("a", Item.class).n() * ctx.payload(Integer.class))
                .on("c", ctx -> ctx.result("a", Item.class).n() * 100)
                .on("d", ctx -> List.of(ctx.result("b", Integer.class), ctx.result("c", Integer.class)))
                .on(queue, ctx -> ctx.input(Item.class).n() + ctx.payload(Item.class).n())
                .start();
        Task task = client.run(queue, new Item(1),
                sequence(block("a"), parallel(block("b").payload(10), block("c")), block("d")));
        assertArrayEquals(new int[] {20, 200}, task.result("d", int[].class));
        assertEquals(8, client.run(queue, new Item(4)).result(Integer.class));
    }

    static final class ValidationException extends RuntimeException {
        ValidationException(String message) {
            super(message);
        }
    }

    @Test
    void retryPolicies() {
        AtomicInteger tries = new AtomicInteger();
        worker.on("check", ctx -> {
            tries.incrementAndGet();
            throw new ValidationException("amount < 0");
        }).on("flaky", ctx -> {
            tries.incrementAndGet();
            if (ctx.attempt() < 4) {
                throw new java.io.IOException("slow");
            }
            return ctx.attempt();
        }).start();
        // The worker reports Throwable.toString(): the class name comes first.
        RetryPolicy policy = new RetryPolicy().initialMs(5)
                .nonRetryableErrors(ValidationException.class.getName());
        var e = assertThrows(TaskFailedException.class,
                () -> client.run(queue, null, block("check"), new TaskOptions().retry(policy)));
        assertEquals(1, tries.getAndSet(0));
        assertEquals(1, e.task().retry().path("non_retryable_errors").size());
        Task task = client.run(queue, null, block("flaky").retry(new RetryPolicy().maxAttempts(4).multiplier(1)),
                new TaskOptions().retry(policy));
        assertEquals(4, task.result("flaky", Integer.class));
        assertEquals(4, tries.get());
        Task waiting = client.submit(queue + "-idle", null, null,
                new TaskOptions().retry(new RetryPolicy().initialMs(60_000).maxMs(90_000).maxAttempts(2)));
        Task details = client.get(waiting.id());
        assertEquals(60_000, details.retry().path("initial_ms").asLong());
        assertEquals(90_000, details.retry().path("max_ms").asLong());
        assertNull(details.nextRetryAtMs());
        assertThrows(ApiException.class,
                () -> client.submit(queue, null, null, new TaskOptions().retry(new RetryPolicy().multiplier(0.5))));
    }

    @Test
    void errorsAreRetriedButFatalOnesAreNot() {
        AtomicInteger tries = new AtomicInteger();
        worker.on("flaky", ctx -> {
            tries.incrementAndGet();
            switch (ctx.attempt()) {
                case 1 -> throw new java.io.IOException("not\0yet");
                case 2 -> throw new StackOverflowError();
                default -> { }
            }
            return "ok";
        }).on("fatal", ctx -> {
            tries.incrementAndGet();
            throw new FatalException("no such order");
        }).on("bad", ctx -> new Object()).start();
        assertEquals("ok", client.run(queue, null, block("flaky")).result("flaky", String.class));
        assertEquals(3, tries.getAndSet(0));
        Map.of("fatal", "no such order", "bad", "JSON", "nobody", "no handler").forEach((name, want) -> {
            var e = assertThrows(TaskFailedException.class, () -> client.run(queue, null, sequence(name, "flaky")));
            assertTrue(e.task().error().contains(want), e.task().error());
        });
        assertEquals(1, tries.get());
    }

    @Test
    void aHungAttemptTimesOutAlthoughItHeartbeats() {
        worker.on(queue, ctx -> {
            Thread.sleep(3000);
            return "late";
        }).start();
        var e = assertThrows(TaskFailedException.class, () -> client.run(
                queue, null, null, new TaskOptions().timeoutMs(1500).maxAttempts(1)));
        assertTrue(e.task().error().contains("timeout_ms (1500 ms)"), e.task().error());
    }

    @Test
    void aSleepFreesTheWorkerAndResumesAfterIt() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        AtomicInteger charges = new AtomicInteger();
        worker.on(queue, ctx -> {
            runs.incrementAndGet();
            ctx.subBlock("charge", String.class, key -> {
                charges.incrementAndGet();
                return "ok";
            });
            ctx.sleep("cool-down", Duration.ofMillis(1500));
            return ctx.attempt();
        }).start();
        long started = System.nanoTime();
        Task task = waitDone(client.submit(queue, null).id());
        assertEquals("succeeded", task.state());
        assertTrue(System.nanoTime() - started >= 1_500_000_000L);
        assertEquals(Integer.valueOf(1), task.result(Integer.class), "a sleep is not a retry");
        assertEquals(2, runs.get());
        assertEquals(1, charges.get());
    }

    @Test
    void aDelayedTaskWaitsAsSleeping() throws Exception {
        worker.on(queue, ctx -> "ran").start();
        long started = System.nanoTime();
        Task task = client.submit(queue, null, null, new TaskOptions().delayMs(1000));
        assertEquals("sleeping", task.state());
        task = waitDone(task.id());
        assertEquals("ran", task.result(String.class));
        assertTrue(System.nanoTime() - started >= 1_000_000_000L);
    }

    private Task waitDone(String id) throws InterruptedException {
        long until = System.nanoTime() + 10_000_000_000L;
        Task task = client.get(id);
        while (!task.done() && System.nanoTime() < until) {
            Thread.sleep(50);
            task = client.get(id);
        }
        return task;
    }

    @Test
    void onFailureSteps() {
        worker.on("charge", ctx -> {
            assertNull(ctx.failure());
            ctx.subBlock("card", String.class, key -> "tx-1");
            throw new FatalException("no answer");
        }).on("refund", ctx -> {
            Failure.Block charge = ctx.failure().blocks().get(0);
            assertNull(charge.subBlock("other", String.class));
            return List.of(ctx.failure().error(), charge.name(), charge.subBlock("card", String.class));
        }).start();
        var e = assertThrows(TaskFailedException.class, () -> client.run(
                queue, null, block("charge"), new TaskOptions().onFailure("refund")));
        String error = "block charge failed: no answer";
        assertEquals(error, e.task().error());
        assertArrayEquals(new String[] {error, "charge", "tx-1"}, e.task().result("refund", String[].class));
    }

    @Test
    void subBlocksResume() {
        List<String> ran = new CopyOnWriteArrayList<>();
        worker.on(queue, ctx -> {
            Item first = ctx.subBlock("pick", Item.class, key -> {
                ran.add(key);
                return new Item(7);
            });
            if (ctx.attempt() == 1) {
                throw new IllegalStateException("crash");
            }
            return ctx.subBlock("pack", String.class, key -> {
                ran.add(key);
                return "packed" + first.n();
            });
        }).start();
        Task task = client.run(queue, null);
        assertEquals("packed7", task.result(String.class));
        assertEquals(List.of(task.id() + ":pick", task.id() + ":pack"), ran);
    }

    @Test
    void labelsFindTasks() throws Exception {
        String batch = UUID.randomUUID().toString();
        Task a = client.submit(queue, 1, null, new TaskOptions().idempotencyKey(batch + "-a")
                .label("batch", batch).label("customer", "acme"));
        Thread.sleep(5);
        Task b = client.submit(queue, 2, null,
                new TaskOptions().labels(Map.of("batch", batch, "customer", "other")));
        assertEquals(Map.of("batch", batch, "customer", "acme"), client.get(a.id()).labels());

        TaskPage all = client.tasks(new TaskFilter().label("batch", batch));
        assertEquals(List.of(b.id(), a.id()), all.tasks().stream().map(TaskSummary::id).toList());
        assertNull(all.next());
        List<TaskSummary> acme = client.tasks(new TaskFilter().queue(queue).states("queued")
                .label("batch", batch).label("customer", "acme")).tasks();
        assertEquals(1, acme.size());
        TaskSummary s = acme.get(0);
        assertEquals(a.id(), s.id());
        assertEquals("acme", s.labels().get("customer"));
        assertEquals(batch + "-a", s.idempotencyKey());
        assertFalse(s.graph());
        assertNull(s.finishedAtMs());
        assertEquals(List.of(a.id()), client.tasks(new TaskFilter().idempotencyPrefix(batch)).tasks()
                .stream().map(TaskSummary::id).toList());
        assertTrue(client.tasks(new TaskFilter().label("batch", batch).states("failed", "expired"))
                .tasks().isEmpty());
        TaskPage one = client.tasks(new TaskFilter().label("batch", batch).limit(1));
        TaskPage rest = client.tasks(new TaskFilter().label("batch", batch).limit(1).after(one.next()));
        assertEquals(b.id(), one.tasks().get(0).id());
        assertEquals(a.id(), rest.tasks().get(0).id());
        assertEquals(List.of(b.id()), client.tasks(new TaskFilter().label("batch", batch)
                .sinceMs(s.createdAtMs() + 1)).tasks().stream().map(TaskSummary::id).toList());
        assertEquals(List.of(a.id()), client.tasks(new TaskFilter().label("batch", batch)
                .untilMs(s.createdAtMs() + 1)).tasks().stream().map(TaskSummary::id).toList());
        ApiException bad = assertThrows(ApiException.class,
                () -> client.tasks(new TaskFilter().states("asleep")));
        assertEquals(400, bad.status());
    }

    @Test
    void heartbeatsKeepALongTask() {
        worker.on(queue, ctx -> {
            Thread.sleep(2500); // the lease is 1 s
            return ctx.attempt();
        }).start();
        assertEquals(1, client.run(queue, null).result(Integer.class));
    }

    @Test
    void cancelReachesTheHandler() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch stopped = new CountDownLatch(1);
        worker.on(queue, ctx -> {
            started.countDown();
            if (ctx.awaitCancelled(Duration.ofSeconds(10))) {
                stopped.countDown();
            }
            return null;
        }).start();
        var late = assertThrows(TaskTimeoutException.class,
                () -> client.run(queue, null, null, new TaskOptions(), Duration.ofMillis(300)));
        assertTrue(started.await(5, TimeUnit.SECONDS));
        client.cancel(late.task().id());
        assertTrue(stopped.await(5, TimeUnit.SECONDS));
    }

    @Test
    void oneKeyRunsInOrder() throws Exception {
        List<Integer> seen = new CopyOnWriteArrayList<>();
        AtomicInteger busy = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(20);
        worker.on(queue, ctx -> {
            int now = busy.incrementAndGet();
            Thread.sleep(5);
            seen.add(now == 1 ? ctx.payload(Integer.class) : -1);
            busy.decrementAndGet();
            done.countDown();
            return null;
        }).start();
        Task last = null;
        for (int i = 0; i < 20; i++) {
            last = client.submit(queue, i, null, new TaskOptions().concurrencyKey("k").idempotencyKey(queue + i));
        }
        Task again = client.submit(queue, 0, null, new TaskOptions().idempotencyKey(queue + 19));
        assertEquals(last.id(), again.id());
        assertFalse(again.created());
        assertTrue(done.await(10, TimeUnit.SECONDS));
        assertEquals(java.util.stream.IntStream.range(0, 20).boxed().toList(), seen);
    }

    @Test
    void closeFinishesRunningWork() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        worker.on(queue, ctx -> {
            started.countDown();
            Thread.sleep(500);
            return "done";
        }).start();
        Task task = client.submit(queue, null);
        assertTrue(started.await(5, TimeUnit.SECONDS));
        long before = System.nanoTime();
        worker.close();
        assertTrue(System.nanoTime() - before < 3_000_000_000L);
        assertEquals("done", client.get(task.id()).result(String.class));
    }

    @Test
    void aSignalWakesAWaitingHandler() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        List<String> charges = new CopyOnWriteArrayList<>();
        CountDownLatch repeated = new CountDownLatch(1); // holds the task open until the repeat is sent
        worker.on(queue, ctx -> {
            runs.incrementAndGet();
            ctx.subBlock("charge", String.class, key -> {
                charges.add(key);
                return "ok";
            });
            Signal got = ctx.awaitSignal("approval", "approve", Duration.ofSeconds(30)).orElseThrow();
            repeated.await(5, TimeUnit.SECONDS);
            return List.of(got.payload(Map.class).get("by"), got.id(), got.name(), got.sentAtMs() > 0);
        }).start();
        Task task = client.submit(queue, null);
        long until = System.nanoTime() + 5_000_000_000L;
        while (!"approve".equals(task.awaitingSignal())) {
            assertTrue(System.nanoTime() < until);
            Thread.sleep(50);
            task = client.get(task.id());
        }
        assertEquals("sleeping", task.state());
        assertTrue(client.signal(task.id(), "s-1", "approve", Map.of("by", "ana")));
        assertFalse(client.signal(task.id(), "s-1", "approve", Map.of("by", "bo")), "a repeat is dropped");
        repeated.countDown();
        Task done = waitFor(task.id());
        assertEquals("succeeded", done.state());
        assertEquals(List.of("ana", "s-1", "approve", true), done.result(List.class));
        assertNull(done.awaitingSignal());
        assertEquals(2, runs.get(), "the handler ran again after the wait");
        assertEquals(1, charges.size(), "a wait is not a retry");
        ApiException ended = assertThrows(ApiException.class, () -> client.signal(done.id(), "s-2", "approve", null));
        assertEquals(409, ended.status());
        assertEquals("task_ended", ended.code());
    }

    @Test
    void aSignalSentBeforeTheWaitIsTakenAtOnce() throws Exception {
        CountDownLatch gate = new CountDownLatch(1);
        worker.on(queue, ctx -> {
            gate.await(5, TimeUnit.SECONDS);
            int first = ctx.awaitSignal("first", "go", Duration.ofMillis(500)).orElseThrow().payload(Integer.class);
            boolean timedOut = ctx.awaitSignal("second", "go", Duration.ofMillis(500)).isEmpty();
            return List.of(first, timedOut);
        }).start();
        Task task = client.submit(queue, null);
        assertTrue(client.signal(task.id(), "early", "go", 7));
        assertTrue(client.signal(task.id(), "unrelated", "other", 8));
        gate.countDown();
        assertEquals(List.of(7, true), waitFor(task.id()).result(List.class));
    }

    @Test
    void aWaitForAStepAnotherKindRecordedFails() throws Exception {
        worker.on(queue, ctx -> {
            ctx.subBlock("step", Map.class, key -> Map.of("wake_at_ms", 1));
            return ctx.awaitSignal("step", "go", Duration.ofSeconds(1));
        }).start();
        Task done = waitFor(client.submit(queue, null).id());
        assertEquals("failed", done.state());
        assertTrue(done.error().contains("not by a wait for a signal"), done.error());
        assertEquals(1, done.json().path("attempt").asInt(), "fatal: not retried");
    }

    private Task waitFor(String id) throws InterruptedException {
        long until = System.nanoTime() + 10_000_000_000L;
        Task task = client.get(id);
        while (!task.done() && System.nanoTime() < until) {
            Thread.sleep(50);
            task = client.get(id);
        }
        return task;
    }

    @Test
    void clientErrors() {
        assertEquals(400, assertThrows(ApiException.class, () -> client.submit("not a queue", null)).status());
        assertThrows(IllegalArgumentException.class, () -> client.submit(queue, new Object()));
        assertThrows(OrchestratorException.class, () -> new Client("http://127.0.0.1:1").get("x"));
        if (System.getenv("API_TOKEN") != null) {
            Client wrong = new Client(System.getenv("ORCH_URL"), "wrong");
            assertEquals(401, assertThrows(ApiException.class, () -> wrong.get("x")).status());
        }
    }
}
