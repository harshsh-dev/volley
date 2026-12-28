package io.github.lightkeel;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** Only a checkpoint that a wait for a signal recorded is read as one. */
class SignalTest {
    private final ObjectMapper mapper = new ObjectMapper();

    private Optional<Signal> outcome(String json) throws Exception {
        return Signal.outcome(mapper.readTree(json), mapper);
    }

    @Test
    void readsOnlyWhatAWaitRecorded() throws Exception {
        Signal got = outcome("{\"signal\":{\"id\":\"a\",\"name\":\"go\",\"payload\":[1],\"sent_at_ms\":5}}")
                .orElseThrow();
        assertEquals("a", got.id());
        assertEquals("go", got.name());
        assertEquals(List.of(1), got.payload(List.class));
        assertEquals(5, got.sentAtMs());
        assertEquals(Optional.empty(), outcome("{\"timed_out\":true}"));
        for (String other : List.of(
                "{\"wake_at_ms\":1}",
                "{\"timed_out\":false}",
                "{\"timed_out\":1}",
                "{\"signal\":null}",
                "{\"signal\":\"go\"}",
                "{\"signal\":{\"id\":\"a\"}}",
                "{\"signal\":{\"id\":\"a\",\"name\":\"go\",\"sent_at_ms\":5},\"timed_out\":true}",
                "{}",
                "[1]",
                "\"ok\"",
                "null")) {
            assertNull(outcome(other), other);
        }
    }
}
