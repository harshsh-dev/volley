package lightkeel

import (
	"context"
	"log/slog"
	"time"
)

// DownstreamOK reports that a call to the downstream resource went through, for its circuit
// breaker. See DownstreamFailed.
func (e *Execution) DownstreamOK(ctx context.Context, resource string) {
	e.reportDownstream(ctx, resource, true)
}

// DownstreamFailed reports that a call to the downstream resource failed: an error or a
// timeout of the other system, not a bad request of this one. When too many of a
// resource's calls fail, its circuit opens and its tasks wait, using up no attempts, until
// a probe goes through. A failed report is logged, not returned.
func (e *Execution) DownstreamFailed(ctx context.Context, resource string) {
	e.reportDownstream(ctx, resource, false)
}

func (e *Execution) reportDownstream(ctx context.Context, resource string, ok bool) {
	var ack struct {
		Circuit string `json:"circuit"`
	}
	// Reported even if the handler's context has ended: a timeout is a failure too.
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	err := e.post(rctx, "downstream", map[string]any{
		"lease_token": e.FencingToken, "resource": resource, "ok": ok,
	}, &ack)
	switch {
	case err != nil:
		slog.Warn("reporting a call failed", "resource", resource, "error", err)
	case ack.Circuit == "open" && !ok:
		slog.Warn("the circuit of the resource is open", "resource", resource)
	}
}
