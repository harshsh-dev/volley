package io.github.lightkeel;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/** Calls to an outside system through {@link Context#effect}: made once per occurrence. */
@EnabledIfEnvironmentVariable(named = "ORCH_URL", matches = ".+")
class EffectTest {
    private final Client client = Client.fromEnv();
    private final String queue = "java-" + UUID.randomUUID();
    private final Worker worker = new Worker(client, queue).concurrency(4);
    private final Map<String, AtomicInteger> calls = new ConcurrentHashMap<>();
    private final HttpServer bank;
    private final String bankUrl;

    /** Counts requests per key: /pay/ answers 201, /hang/ not before 5 s. */
    EffectTest() throws Exception {
        client.configureQueue(queue, Map.of("retry_backoff_ms", 10, "lease_ms", 2000, "max_attempts", 3));
        bank = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        bank.setExecutor(Executors.newCachedThreadPool());
        bank.createContext("/", exchange -> {
            String[] parts = exchange.getRequestURI().getPath().split("/");
            String key = parts[parts.length - 1];
            calls.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
            if (parts[1].equals("hang")) {
                try {
                    Thread.sleep(5000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                exchange.close();
                return;
            }
            byte[] answer = ("paid " + key).getBytes();
            exchange.sendResponseHeaders(201, answer.length);
            exchange.getResponseBody().write(answer);
            exchange.close();
        });
        bank.start();
        bankUrl = "http://127.0.0.1:" + bank.getAddress().getPort();
    }

    @AfterEach
    void stop() {
        worker.close();
        bank.stop(0);
    }

    private int count(String key) {
        AtomicInteger n = calls.get(key);
        return n == null ? 0 : n.get();
    }

    private static String closedUrl() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return "http://127.0.0.1:" + s.getLocalPort();
        }
    }

    /** Per attempt: a URL to pay through, or "fail" to fail before sending. */
    private void payThrough(String... targets) {
        worker.on(queue, ctx -> {
            String target = targets[Math.min(ctx.attempt(), targets.length) - 1];
            String key = ctx.input(String.class);
            EffectResult got = ctx.effect(queue, key, call -> {
                if (target.equals("fail")) {
                    throw new IllegalStateException("validation service down");
                }
                HttpResponse<String> resp = call.send(
                        HttpRequest.newBuilder(URI.create(target + "/" + call.key()))
                                .POST(HttpRequest.BodyPublishers.noBody()),
                        Duration.ofMillis(300),
                        HttpResponse.BodyHandlers.ofString());
                return Decided.confirmed(resp.body());
            });
            return Map.of("state", got.state(), "value", got.value());
        }).start();
    }

    private static String key() {
        return "order-" + UUID.randomUUID();
    }

    @Test
    void aConfirmedCallIsMadeOnceForAllTasksOfItsOccurrence() {
        payThrough(bankUrl + "/pay");
        String key = key();
        Task first = client.run(queue, key);
        assertEquals("confirmed", first.json().path("result").path("state").asText());
        assertEquals("paid " + key, first.json().path("result").path("value").asText());
        Task again = client.run(queue, key);
        assertEquals(first.json().path("result"), again.json().path("result"));
        assertEquals(1, count(key));
        JsonNode entry = client.effect(queue, key).orElseThrow();
        assertEquals("confirmed", entry.path("state").asText());
        assertEquals(first.id(), entry.path("task_id").asText());
        assertTrue(client.effect(queue, "never").isEmpty());
    }

    @Test
    void aFailureBeforeSendingIsRetriedAndPaysOnce() {
        payThrough("fail", bankUrl + "/pay");
        String key = key();
        Task task = client.run(queue, key);
        assertEquals(2, task.json().path("attempt").asInt());
        assertEquals(1, count(key));
    }

    @Test
    void aConnectionThatNeverOpenedCountsAsNotSent() throws Exception {
        payThrough(closedUrl() + "/pay", bankUrl + "/pay");
        String key = key();
        Task task = client.run(queue, key);
        assertEquals(2, task.json().path("attempt").asInt());
        assertEquals(1, count(key));
    }

    private Task until(String id, String state) {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (true) {
            Task task = client.get(id);
            if (task.state().equals(state)) {
                return task;
            }
            assertTrue(System.nanoTime() < deadline, "not " + state + ": " + task.json());
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    @Test
    void aCallThatTimedOutAfterSendingIsNeverRepeated() {
        // No verifier for the resource (the queue's name): the task waits for a decision.
        payThrough(bankUrl + "/hang", bankUrl + "/pay");
        String key = key();
        Task task = client.submit(queue, key);
        Task waiting = until(task.id(), "needs_reconciliation");
        assertEquals(1, waiting.json().path("attempt").asInt());
        assertEquals(key, waiting.awaitingEffect().path("key").asText());
        JsonNode entry = client.effect(queue, key).orElseThrow();
        assertEquals("sent_unknown", entry.path("state").asText());
        assertTrue(entry.path("needs_reconciliation").asBoolean());
        // Nor by another task for the same order: it waits for the same decision.
        Task other = client.submit(queue, key);
        until(other.id(), "needs_reconciliation");
        assertEquals(1, count(key));
        // Someone checks with the bank and decides; both go on with the saved value.
        client.reconcile(task.id(), "confirmed", "p-1", "ana", "in the statement");
        for (Task t : new Task[] {task, other}) {
            JsonNode result = until(t.id(), "succeeded").json().path("result");
            assertEquals("confirmed", result.path("state").asText());
            assertEquals("p-1", result.path("value").asText());
        }
        assertEquals(1, count(key));
        var conflict = assertThrows(ApiException.class, () -> client.reconcile(task.id(), "confirmed", null, "ana", null));
        assertEquals("effect_conflict", conflict.code());
    }

    @Test
    void aVerifierThatAnswersUnknownThreeTimesThenConfirmedMakesTheTaskSucceedWithoutASecondCall() {
        String verify = queue + "-verify";
        client.configureQueue(verify, Map.of(
                "lease_ms", 2000,
                "verifies", Map.of(
                        "resource", queue,
                        "first_backoff_ms", 20,
                        "max_backoff_ms", 100,
                        "max_attempts", 10,
                        "verify_within_ms", 60000)));
        java.util.List<JsonNode> asked = new java.util.concurrent.CopyOnWriteArrayList<>();
        Worker verifier = new Worker(client, verify);
        try {
            verifier.on(verify, ctx -> {
                asked.add(ctx.input(JsonNode.class));
                return asked.size() <= 3
                        ? Map.of("state", "unknown")
                        : Map.of("state", "confirmed", "outcome", "paid, says the bank");
            }).start();
            payThrough(bankUrl + "/hang", bankUrl + "/pay");
            String key = key();
            Task task = client.run(queue, key);
            assertEquals("confirmed", task.json().path("result").path("state").asText());
            assertEquals("paid, says the bank", task.json().path("result").path("value").asText());
            assertEquals(1, task.json().path("attempt").asInt());
            assertEquals(1, count(key));
            assertEquals(4, asked.size());
            assertEquals(queue, asked.get(0).path("resource").asText());
            assertEquals(key, asked.get(0).path("key").asText());
            assertEquals(task.id(), asked.get(0).path("task_id").asText());
        } finally {
            verifier.close();
        }
    }
}
