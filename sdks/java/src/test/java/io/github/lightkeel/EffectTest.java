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
            EffectResult got = ctx.effect("payments", key, call -> {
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
        JsonNode entry = client.effect("payments", key).orElseThrow();
        assertEquals("confirmed", entry.path("state").asText());
        assertEquals(first.id(), entry.path("task_id").asText());
        assertTrue(client.effect("payments", "never").isEmpty());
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

    @Test
    void aCallThatTimedOutAfterSendingIsNeverRepeated() {
        payThrough(bankUrl + "/hang", bankUrl + "/pay");
        String key = key();
        var failed = assertThrows(TaskFailedException.class, () -> client.run(queue, key));
        Task task = failed.task();
        assertEquals(1, task.json().path("attempt").asInt());
        assertTrue(task.error().contains("no known outcome"), task.error());
        assertEquals("sent_unknown", client.effect("payments", key).orElseThrow().path("state").asText());
        var other = assertThrows(TaskFailedException.class, () -> client.run(queue, key));
        assertTrue(other.task().error().contains(task.id()), other.task().error());
        assertEquals(1, count(key));
    }
}
