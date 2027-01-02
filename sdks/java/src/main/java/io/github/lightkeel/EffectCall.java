package io.github.lightkeel;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.ConnectException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Handed to the function that makes a call to an outside system: tells the side-effect ledger
 * when the request goes out. See {@link Context#effect}.
 */
public final class EffectCall {
    private final Context ctx;
    private final String resource;
    private final String key;
    volatile boolean sent;
    volatile boolean notSent;

    EffectCall(Context ctx, String resource, String key) {
        this.ctx = ctx;
        this.resource = resource;
        this.key = key;
    }

    /** The occurrence the call is for. */
    public String key() {
        return key;
    }

    /**
     * Call right before the request goes out. It returns once the orchestrator has recorded that
     * the outcome may from now on be unknown; until then nothing may be sent. After an exception
     * here, nothing was sent.
     */
    public void sending() {
        if (sent) {
            return;
        }
        ObjectNode body = ctx.mapper().createObjectNode().put("resource", resource).put("key", key);
        try {
            ctx.post("effects/sending", body);
        } catch (OrchestratorException e) {
            if (e.leaseLost()) {
                throw new LeaseLostException();
            }
            throw e;
        }
        sent = true;
    }

    /** Nothing went out after all: the next attempt calls again. */
    public void notSent() {
        notSent = true;
    }

    /**
     * Sends an HTTP request as the call, with the attempt's deadline like {@link Context#send}:
     * records {@link #sending} first, and {@link #notSent} if the connection could not be made.
     * Any other failure leaves the outcome unknown.
     */
    public <T> HttpResponse<T> send(HttpRequest.Builder request, Duration timeout, HttpResponse.BodyHandler<T> body)
            throws IOException, InterruptedException {
        ctx.timeoutFor(timeout);
        sending();
        try {
            return ctx.send(request, timeout, body);
        } catch (ConnectException e) {
            notSent();
            throw e;
        }
    }
}
