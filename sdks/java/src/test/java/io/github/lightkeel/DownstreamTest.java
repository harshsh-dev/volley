package io.github.lightkeel;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/** Calls reported for a resource's circuit breaker. */
@EnabledIfEnvironmentVariable(named = "ORCH_URL", matches = ".+")
class DownstreamTest {
    private final Client client = Client.fromEnv();
    private final String queue = "java-" + UUID.randomUUID();
    private final String resource = queue + "-bank";

    @Test
    void failuresReportedByAHandlerOpenTheCircuitAndTheNextTaskWaits() throws Exception {
        client.configureResource(resource, Map.of(
                "breaker", Map.of("failure_percent", 50, "min_calls", 2, "open_ms", 60000)));
        client.configureQueue(queue, Map.of("resource", resource, "lease_ms", 2000, "max_attempts", 3));
        Worker worker = new Worker(client, queue).concurrency(2);
        try {
            worker.on(queue, ctx -> {
                ctx.downstreamOk(resource);
                ctx.downstreamFailed(resource);
                ctx.downstreamFailed(resource);
                return "done";
            }).start();
            assertEquals("done", client.run(queue, null).json().path("result").asText());
            JsonNode circuit = client.resource(resource).path("circuit");
            // 1 of 2 failed opened it; a report while it is open counts for nothing.
            assertEquals("open", circuit.path("state").asText());
            assertEquals(2, circuit.path("calls").asInt());
            assertEquals(1, circuit.path("failed").asInt());
            Task waiting = client.submit(queue, null);
            Thread.sleep(300);
            Task task = client.get(waiting.id());
            assertEquals("queued", task.state());
            assertEquals(0, task.json().path("attempt").asInt());
            client.cancel(waiting.id());
        } finally {
            worker.close();
        }
    }
}
