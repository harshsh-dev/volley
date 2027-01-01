package io.github.lightkeel;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/** A worker stops its handlers at their deadline, without hearing it from the orchestrator. */
class DeadlineTest {
    private static Context context(Long deadlineInMs) {
        ObjectNode leased = new ObjectMapper().createObjectNode()
                .put("id", "t").put("queue", "q").put("attempt", 1).put("lease_token", 1).put("lease_ms", 30_000);
        if (deadlineInMs != null) {
            leased.put("deadline_in_ms", deadlineInMs);
        }
        return new Context(new Client("http://127.0.0.1:1"), leased);
    }

    @Test
    void withoutALimitACallKeepsItsOwnTimeout() {
        Context ctx = context(null);
        assertTrue(ctx.deadline().isEmpty());
        assertTrue(ctx.remaining().isEmpty());
        assertEquals(Duration.ofSeconds(90), ctx.timeoutFor(Duration.ofSeconds(90)));
        assertFalse(ctx.timedOut() || ctx.cancelled());
    }

    @Test
    void aCallGetsTheShorterOfItsTimeoutAndTheTimeLeft() {
        Context ctx = context(10_000L);
        assertEquals(Duration.ofSeconds(1), ctx.timeoutFor(Duration.ofSeconds(1)));
        Duration cut = ctx.timeoutFor(Duration.ofMinutes(1));
        assertTrue(cut.compareTo(Duration.ofSeconds(9)) > 0, cut.toString());
        assertTrue(cut.compareTo(Duration.ofSeconds(10).minus(Context.CALL_MARGIN)) <= 0, cut.toString());
        assertTrue(ctx.deadline().isPresent());
    }

    @Test
    void noCallIsMadeWithLessThanTheMarginLeft() throws Exception {
        Context ctx = context(Context.CALL_MARGIN.toMillis() / 2);
        var e = assertThrows(NoTimeLeftException.class, () -> ctx.timeoutFor(Duration.ofSeconds(1)));
        assertTrue(e.getMessage().contains("not enough time left"), e.getMessage());
        assertThrows(NoTimeLeftException.class, () -> ctx.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:1/never")), Duration.ofSeconds(1),
                HttpResponse.BodyHandlers.discarding()));
        Thread.sleep(Context.CALL_MARGIN.toMillis());
        assertEquals(Duration.ZERO, ctx.remaining().orElseThrow(), "never negative");
        assertTrue(ctx.timedOut() && ctx.cancelled(), "past the deadline");
    }

    @Test
    void sendSaysWhenItCannotConnect() {
        Context ctx = context(5_000L);
        var e = assertThrows(java.net.ConnectException.class, () -> ctx.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:1/x")), Duration.ofSeconds(1),
                HttpResponse.BodyHandlers.discarding()));
        assertTrue(e.getMessage().startsWith("GET http://127.0.0.1:1/x: could not connect"), e.getMessage());
    }

    /** Leases of 30 s: heartbeats every 10 s, so only the worker's own deadline can stop a handler. */
    @Nested
    @EnabledIfEnvironmentVariable(named = "ORCH_URL", matches = ".+")
    class AgainstAnOrchestrator {
        private final Client client = Client.fromEnv();
        private final String queue = "java-" + UUID.randomUUID();
        private final Worker worker = new Worker(client, queue).concurrency(4);

        AgainstAnOrchestrator() {
            client.configureQueue(queue, Map.of("retry_backoff_ms", 10, "lease_ms", 30_000, "max_attempts", 1));
        }

        @AfterEach
        void stop() {
            worker.close();
        }

        @Test
        void theHandlerSeesTheTimeLeft() {
            worker.on(queue, ctx -> ctx.remaining().map(Duration::toMillis).orElse(-1L)).start();
            assertEquals(-1L, client.run(queue, null).result(Long.class));
            long left = client.run(queue, null, null, new TaskOptions().timeoutMs(5000)).result(Long.class);
            assertTrue(left >= 4500 && left <= 5000, "" + left);
            left = client.run(queue, null, null, new TaskOptions().timeoutMs(5000).maxDurationMs(2000))
                    .result(Long.class);
            assertTrue(left >= 1500 && left <= 2000, "the earlier limit: " + left);
        }

        @Test
        void aHungHandlerIsInterruptedAtItsDeadline() throws Exception {
            BlockingQueue<Long> ran = new ArrayBlockingQueue<>(1);
            worker.on(queue, ctx -> {
                long began = System.nanoTime();
                try {
                    Thread.sleep(60_000);
                    return "late";
                } finally {
                    ran.add((System.nanoTime() - began) / 1_000_000);
                }
            }).start();
            var e = assertThrows(TaskFailedException.class, () -> client.run(
                    queue, null, null, new TaskOptions().timeoutMs(1000)));
            assertTrue(e.task().error().contains("timeout_ms (1000 ms)"), e.task().error());
            long took = ran.poll(5, TimeUnit.SECONDS);
            assertTrue(took >= 900 && took < 1500, "interrupted after " + took + " ms; the deadline was 1 s");
        }

        @Test
        void aTimedOutAttemptIsRetriedOnceItsHandlerStops() {
            // Leases of 30 s: unless the worker says it stopped, the retry waits for them.
            client.configureQueue(queue, Map.of(
                    "retry_backoff_ms", 10, "lease_ms", 30_000, "max_attempts", 2, "overlap_attempts", false));
            AtomicLong firstEnded = new AtomicLong();
            worker.on(queue, ctx -> {
                if (ctx.attempt() == 1) {
                    try {
                        Thread.sleep(60_000);
                    } finally {
                        firstEnded.set(System.nanoTime());
                    }
                }
                if (firstEnded.get() == 0 || System.nanoTime() - firstEnded.get() < 0) {
                    throw new FatalException("the retry started before the first attempt stopped");
                }
                return ctx.attempt();
            }).start();
            long began = System.nanoTime();
            Task done = client.run(queue, null, null, new TaskOptions().timeoutMs(1000));
            assertEquals(2, done.result(Integer.class));
            long took = (System.nanoTime() - began) / 1_000_000;
            assertTrue(took < 4000, "the retry waited for the lease: " + took + " ms");
        }

        @Test
        void aCallNeverOutlivesTheAttempt() throws Exception {
            try (ServerSocket silent = new ServerSocket(0)) {
                List<Socket> held = new CopyOnWriteArrayList<>();
                Thread accept = new Thread(() -> {
                    try {
                        while (true) {
                            held.add(silent.accept());
                        }
                    } catch (Exception done) {
                        // closed
                    }
                });
                accept.setDaemon(true);
                accept.start();
                String target = "http://127.0.0.1:" + silent.getLocalPort() + "/pay";
                BlockingQueue<Long> took = new ArrayBlockingQueue<>(1);
                BlockingQueue<String> message = new ArrayBlockingQueue<>(1);
                worker.on(queue, ctx -> {
                    long began = System.nanoTime();
                    try {
                        ctx.send(HttpRequest.newBuilder(URI.create(target)).POST(HttpRequest.BodyPublishers.noBody()),
                                Duration.ofMinutes(1), HttpResponse.BodyHandlers.discarding());
                        return "answered";
                    } catch (HttpTimeoutException e) {
                        took.add((System.nanoTime() - began) / 1_000_000);
                        message.add(e.getMessage());
                        throw new FatalException(e.getMessage());
                    }
                }).start();
                var e = assertThrows(TaskFailedException.class, () -> client.run(
                        queue, null, null, new TaskOptions().timeoutMs(1000)));
                String call = message.poll(5, TimeUnit.SECONDS);
                assertNotNull(call, "the call ended with a timeout");
                assertTrue(call.startsWith("POST " + target + ": timed out after "), call);
                // On a loaded machine the report can lose the race against the attempt's deadline;
                // then the orchestrator's timeout is recorded instead, which is also correct.
                String error = e.task().error();
                assertTrue(error.equals(call) || error.contains("timeout_ms (1000 ms)"), error);
                long ms = took.poll(5, TimeUnit.SECONDS);
                assertTrue(ms >= 800 && ms < 1000, "the call took " + ms + " ms");
                for (Socket s : held) {
                    s.close();
                }
            }
        }

        @Test
        void aWorkerCutOffFromTheOrchestratorStopsItsHandler() throws Exception {
            client.configureQueue(queue, Map.of("retry_backoff_ms", 10, "lease_ms", 1000, "max_attempts", 1));
            // The worker talks through a proxy that refuses every heartbeat.
            String orch = System.getenv("ORCH_URL").split(",")[0];
            HttpClient forward = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
            HttpServer proxy = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            proxy.setExecutor(java.util.concurrent.Executors.newCachedThreadPool());
            proxy.createContext("/", exchange -> {
                byte[] body = exchange.getRequestBody().readAllBytes();
                int status;
                byte[] answer;
                if (exchange.getRequestURI().getPath().endsWith("/heartbeat")) {
                    status = 503;
                    answer = "cut off".getBytes();
                } else {
                    HttpRequest.Builder out = HttpRequest.newBuilder(URI.create(orch + exchange.getRequestURI()))
                            .method(exchange.getRequestMethod(), HttpRequest.BodyPublishers.ofByteArray(body));
                    exchange.getRequestHeaders().forEach((k, vs) -> {
                        if (List.of("content-type", "authorization").contains(k.toLowerCase())) {
                            vs.forEach(v -> out.header(k, v));
                        }
                    });
                    try {
                        HttpResponse<byte[]> resp = forward.send(out.build(), HttpResponse.BodyHandlers.ofByteArray());
                        status = resp.statusCode();
                        answer = resp.body();
                        resp.headers().firstValue("content-type")
                                .ifPresent(v -> exchange.getResponseHeaders().add("content-type", v));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        status = 502;
                        answer = new byte[0];
                    }
                }
                exchange.sendResponseHeaders(status, answer.length == 0 ? -1 : answer.length);
                exchange.getResponseBody().write(answer);
                exchange.close();
            });
            proxy.start();
            String token = System.getenv("API_TOKEN");
            Client cutOff = new Client("http://127.0.0.1:" + proxy.getAddress().getPort(), token);
            BlockingQueue<Long> ran = new ArrayBlockingQueue<>(1);
            try (Worker w = new Worker(cutOff, queue).concurrency(1)) {
                w.on(queue, ctx -> {
                    long began = System.nanoTime();
                    try {
                        Thread.sleep(10_000);
                        return "ran on";
                    } finally {
                        ran.add((System.nanoTime() - began) / 1_000_000);
                    }
                }).start();
                client.submit(queue, null);
                Long took = ran.poll(5, TimeUnit.SECONDS);
                assertNotNull(took, "the handler ran on without a lease");
                assertTrue(took >= 800 && took < 1600, "stopped after " + took + " ms; the lease is 1 s, less a tenth");
            } finally {
                proxy.stop(0);
            }
        }
    }
}
