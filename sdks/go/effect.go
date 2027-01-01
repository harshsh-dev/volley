package lightkeel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"
)

// EffectState is where a call to an outside system stands in the side-effect ledger.
type EffectState string

const (
	// EffectNotSent: recorded, and nothing went out. Always safe to call.
	EffectNotSent EffectState = "not_sent"
	// EffectSentUnknown: the request may have gone out, and nothing says what came of it.
	// Never called again by itself.
	EffectSentUnknown EffectState = "sent_unknown"
	// EffectConfirmed: the outside system did it.
	EffectConfirmed EffectState = "confirmed"
	// EffectRejected: the outside system refused it.
	EffectRejected EffectState = "rejected"
)

// Decided is what a call came to, as the handler tells it: Confirmed, Rejected or NotSent.
type Decided struct {
	state EffectState
	value any
}

// Confirmed: the outside system did it. value is saved and returned to later attempts.
func Confirmed(value any) Decided { return Decided{EffectConfirmed, value} }

// Rejected: the outside system refused it. Saved like a confirmation.
func Rejected(value any) Decided { return Decided{EffectRejected, value} }

// NotSent: nothing went out after all (the connection failed, say). The next attempt
// calls again.
func NotSent() Decided { return Decided{state: EffectNotSent} }

// EffectResult is what came of a call: now, or in an earlier attempt or task.
type EffectResult struct {
	// State is EffectConfirmed or EffectRejected.
	State EffectState
	// Value is what was saved with it.
	Value json.RawMessage
}

// EffectRecord is one entry of the side-effect ledger.
type EffectRecord struct {
	Resource    string          `json:"resource"`
	Key         string          `json:"key"`
	State       EffectState     `json:"state"`
	TaskID      string          `json:"task_id"`
	Attempt     int             `json:"attempt"`
	CreatedAtMs int64           `json:"created_at_ms"`
	UpdatedAtMs int64           `json:"updated_at_ms"`
	SendingAtMs int64           `json:"sending_at_ms"`
	DecidedAtMs int64           `json:"decided_at_ms"`
	Outcome     json.RawMessage `json:"outcome"`
	ExpiresAtMs int64           `json:"expires_at_ms"`
}

// Effect reads one entry of the side-effect ledger; nil if there is none.
func (c *Client) Effect(ctx context.Context, resource, key string) (*EffectRecord, error) {
	var e EffectRecord
	err := c.call(ctx, http.MethodGet, "/v1/effects/"+url.PathEscape(resource)+"/"+url.PathEscape(key), "", nil, &e)
	var api *APIError
	if errors.As(err, &api) && api.Status == http.StatusNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &e, nil
}

// EffectCall is handed to the function that makes the call: it tells the ledger when the
// request goes out.
type EffectCall struct {
	e        *Execution
	resource string
	key      string
	sent     atomic.Bool
	notSent  atomic.Bool
}

// Key is the occurrence the call is for.
func (c *EffectCall) Key() string { return c.key }

// Sending: call right before the request goes out. It returns once the orchestrator has
// recorded that the outcome may from now on be unknown; until then nothing may be sent.
// After an error here, nothing was sent.
func (c *EffectCall) Sending(ctx context.Context) error {
	if c.sent.Load() {
		return nil
	}
	err := c.e.post(ctx, "effects/sending", map[string]any{
		"lease_token": c.e.FencingToken, "resource": c.resource, "key": c.key,
	}, nil)
	switch {
	case leaseLost(err):
		return ErrLeaseLost
	case err != nil:
		return fmt.Errorf("could not record that effect %s/%s is sending: %w", c.resource, c.key, err)
	}
	c.sent.Store(true)
	return nil
}

// NotSent: nothing went out after all. The next attempt calls again.
func (c *EffectCall) NotSent() { c.notSent.Store(true) }

// Do sends an HTTP request as the call, with the attempt's deadline like Execution.Do: it
// records Sending first, and NotSent if the connection could not be made. Any other
// failure leaves the outcome unknown.
func (c *EffectCall) Do(req *http.Request, timeout time.Duration) (*http.Response, error) {
	if _, err := c.e.TimeoutFor(timeout); err != nil {
		return nil, err
	}
	if err := c.Sending(req.Context()); err != nil {
		return nil, err
	}
	resp, err := c.e.Do(req, timeout)
	var opErr *net.OpError
	var netErr net.Error
	if err != nil && errors.As(err, &opErr) && opErr.Op == "dial" && !(errors.As(err, &netErr) && netErr.Timeout()) {
		c.NotSent()
	}
	return resp, err
}

// Effect makes a call to an outside system at most once for one business occurrence:
// resource names the system ("payments"), key the occurrence ("order-123:2027-01"), the same
// for every attempt and every task that is about it.
//
// The call is recorded before f runs. f calls call.Sending (or uses call.Do) right before
// the request goes out, and says what came of it.
//   - An error before Sending leaves the call not sent: the attempt's retry calls again.
//   - After Sending, an error, a deadline, a cancel or a crash leaves the outcome unknown,
//     and it is never called again by itself: Effect returns a Fatal error then, and in every
//     later attempt or task for the same occurrence.
//   - Once confirmed or rejected, f is not run again: later attempts and tasks get the saved
//     result.
//
// While another execution may be sending the same occurrence, Effect returns an error that
// is retried.
func (e *Execution) Effect(ctx context.Context, resource, key string, f func(ctx context.Context, call *EffectCall) (Decided, error)) (*EffectResult, error) {
	var begun struct {
		State   EffectState     `json:"state"`
		Call    bool            `json:"call"`
		Outcome json.RawMessage `json:"outcome"`
		TaskID  string          `json:"task_id"`
	}
	err := e.post(ctx, "effects", map[string]any{
		"lease_token": e.FencingToken, "resource": resource, "key": key,
	}, &begun)
	var api *APIError
	switch {
	case leaseLost(err):
		return nil, ErrLeaseLost
	case errors.As(err, &api) && api.Code == "effect_busy":
		return nil, err
	case rejected(err):
		return nil, Fatal(fmt.Errorf("effect %s/%s: %w", resource, key, err))
	case err != nil:
		return nil, fmt.Errorf("effect %s/%s: %w", resource, key, err)
	}
	if !begun.Call {
		switch begun.State {
		case EffectConfirmed, EffectRejected:
			return &EffectResult{State: begun.State, Value: begun.Outcome}, nil
		default:
			return nil, unknownEffect(resource, key, "sent by task "+begun.TaskID+" with no known outcome")
		}
	}
	call := &EffectCall{e: e, resource: resource, key: key}
	decided, ferr := f(ctx, call)
	sent := call.sent.Load()
	if ferr != nil {
		if errors.Is(ferr, ErrLeaseLost) {
			return nil, ferr
		}
		if !sent {
			return nil, ferr
		}
		if !call.notSent.Load() {
			return nil, unknownEffect(resource, key, ferr.Error())
		}
		decided = NotSent()
	}
	var value json.RawMessage
	if decided.state != EffectNotSent {
		if value, err = json.Marshal(decided.value); err != nil {
			return nil, unknownEffect(resource, key, "the outcome is not JSON: "+err.Error())
		}
	}
	if sent || decided.state != EffectNotSent {
		e.recordEffect(ctx, resource, key, decided.state, value)
	}
	switch {
	case decided.state == EffectNotSent && ferr != nil:
		return nil, ferr
	case decided.state == EffectNotSent:
		return nil, fmt.Errorf("effect %s/%s was not sent; the next attempt sends it", resource, key)
	case decided.state == "":
		return nil, Fatal(errors.New("the function gave no outcome: return Confirmed, Rejected or NotSent"))
	}
	return &EffectResult{State: decided.state, Value: value}, nil
}

// recordEffect saves the outcome. Tried a few times: without it the entry stays
// sent_unknown, which is safe but needs someone to look at it.
func (e *Execution) recordEffect(ctx context.Context, resource, key string, state EffectState, value json.RawMessage) {
	body := map[string]any{"lease_token": e.FencingToken, "resource": resource, "key": key, "state": state}
	if value != nil {
		body["outcome"] = value
	}
	// The handler's context may have ended (a deadline); the answer still counts.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	backoff := 100 * time.Millisecond
	for tries := 1; ; tries++ {
		err := e.post(ctx, "effects/outcome", body, nil)
		if err == nil {
			return
		}
		if rejected(err) || tries == 5 {
			slog.Warn("could not record the effect's outcome; it stays sent_unknown", "resource", resource, "key", key, "error", err)
			return
		}
		sleep(ctx, backoff)
		backoff *= 2
	}
}

func unknownEffect(resource, key, why string) error {
	return Fatal(fmt.Errorf("effect %s/%s may have gone out, with no known outcome (%s); it is not sent again until its outcome is known", resource, key, why))
}
