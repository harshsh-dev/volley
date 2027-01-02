package lightkeel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// bank counts requests per key: /pay/ answers 201, /hang/ never.
type bank struct {
	sync.Mutex
	calls map[string]int
	url   string
}

func newBank(t *testing.T) *bank {
	b := &bank{calls: map[string]int{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(r.URL.Path, "/")
		key := parts[len(parts)-1]
		b.Lock()
		b.calls[key]++
		b.Unlock()
		if parts[1] == "hang" {
			<-r.Context().Done()
			return
		}
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, "paid %s", key)
	}))
	t.Cleanup(srv.Close)
	b.url = srv.URL
	return b
}

func (b *bank) count(key string) int {
	b.Lock()
	defer b.Unlock()
	return b.calls[key]
}

// closedURL is an address nobody listens on: connecting fails at once.
func closedURL(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	addr := l.Addr().String()
	l.Close()
	return "http://" + addr
}

// payHandler pays through the URL given for each attempt; "fail" fails before sending.
// payHandler pays through resource, which each test names apart: tests share the server.
func payHandler(resource string, urls ...string) Handler {
	return func(ctx context.Context, e *Execution) (any, error) {
		var key string
		if err := e.Input(&key); err != nil {
			return nil, Fatal(err)
		}
		target := urls[min(e.Attempt, len(urls))-1]
		got, err := e.Effect(ctx, resource, key, func(ctx context.Context, call *EffectCall) (Decided, error) {
			if target == "fail" {
				return Decided{}, errors.New("validation service down")
			}
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, target+"/"+call.Key(), nil)
			resp, err := call.Do(req, 300*time.Millisecond)
			if err != nil {
				return Decided{}, err
			}
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			return Confirmed(string(body)), nil
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"state": got.State, "value": got.Value}, nil
	}
}

func payKey(t *testing.T) string { return fmt.Sprintf("order-%d", time.Now().UnixNano()) }

func effectState(t *testing.T, ctx context.Context, client *Client, resource, key string) EffectState {
	t.Helper()
	e, err := client.Effect(ctx, resource, key)
	check(t, err)
	if e == nil {
		return ""
	}
	return e.State
}

func TestAConfirmedCallIsMadeOnceForAllTasksOfItsOccurrence(t *testing.T) {
	ctx, client, w := setup(t)
	b := newBank(t)
	w.On(w.queue, payHandler(w.queue, b.url+"/pay"))
	start(t, w)
	key := payKey(t)
	first, err := client.Run(ctx, Request{Queue: w.queue, Payload: key})
	check(t, err)
	var got struct {
		State EffectState
		Value string
	}
	check(t, json.Unmarshal(first.Result, &got))
	if got.State != EffectConfirmed || got.Value != "paid "+key {
		t.Fatal(string(first.Result))
	}
	second, err := client.Run(ctx, Request{Queue: w.queue, Payload: key})
	check(t, err)
	if string(second.Result) != string(first.Result) || b.count(key) != 1 {
		t.Fatal("paid again:", string(second.Result), b.count(key))
	}
	if s := effectState(t, ctx, client, w.queue, key); s != EffectConfirmed {
		t.Fatal(s)
	}
}

func TestAFailureBeforeSendingIsRetriedAndPaysOnce(t *testing.T) {
	ctx, client, w := setup(t)
	b := newBank(t)
	w.On(w.queue, payHandler(w.queue, "fail", b.url+"/pay"))
	start(t, w)
	key := payKey(t)
	task, err := client.Run(ctx, Request{Queue: w.queue, Payload: key})
	check(t, err)
	if task.Attempt != 2 || b.count(key) != 1 {
		t.Fatal(task.Attempt, b.count(key))
	}
}

func TestAConnectionThatNeverOpenedCountsAsNotSent(t *testing.T) {
	ctx, client, w := setup(t)
	b := newBank(t)
	w.On(w.queue, payHandler(w.queue, closedURL(t)+"/pay", b.url+"/pay"))
	start(t, w)
	key := payKey(t)
	task, err := client.Run(ctx, Request{Queue: w.queue, Payload: key})
	check(t, err)
	if task.Attempt != 2 || b.count(key) != 1 {
		t.Fatal(task.Attempt, b.count(key))
	}
}

func untilState(t *testing.T, ctx context.Context, client *Client, id string, want State) *Task {
	t.Helper()
	for {
		task, err := client.Get(ctx, id)
		check(t, err)
		if task.State == want {
			return task
		}
		if ctx.Err() != nil {
			t.Fatalf("not %s: %+v", want, task)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestACallThatTimedOutAfterSendingIsNeverRepeated(t *testing.T) {
	ctx, client, w := setup(t)
	b := newBank(t)
	w.On(w.queue, payHandler(w.queue, b.url+"/hang", b.url+"/pay"))
	start(t, w)
	key := payKey(t)
	// No verifier for its resource: the task waits for a decision.
	task, err := client.Submit(ctx, Request{Queue: w.queue, Payload: key})
	check(t, err)
	waiting := untilState(t, ctx, client, task.ID, NeedsReconciliation)
	if waiting.Attempt != 1 || waiting.AwaitingEffect == nil || waiting.AwaitingEffect.Key != key {
		t.Fatalf("%+v", waiting)
	}
	if e, err := client.Effect(ctx, w.queue, key); err != nil || e.State != EffectSentUnknown || !e.NeedsReconciliation {
		t.Fatal(e, err)
	}
	// Nor by another task for the same order: it waits for the same decision.
	other, err := client.Submit(ctx, Request{Queue: w.queue, Payload: key})
	check(t, err)
	untilState(t, ctx, client, other.ID, NeedsReconciliation)
	if b.count(key) != 1 {
		t.Fatal("paid", b.count(key), "times")
	}
	// Someone checks with the bank and decides; both go on with the saved value.
	_, err = client.Reconcile(ctx, task.ID, ReconcileRequest{Outcome: "confirmed", Value: "p-1", Actor: "ana", Reason: "in the statement"})
	check(t, err)
	for _, id := range []string{task.ID, other.ID} {
		done := untilState(t, ctx, client, id, Succeeded)
		if !strings.Contains(string(done.Result), `"p-1"`) {
			t.Fatal(string(done.Result))
		}
	}
	if b.count(key) != 1 {
		t.Fatal("paid", b.count(key), "times")
	}
	// A task that waits for nothing cannot be reconciled.
	var api *APIError
	if _, err := client.Reconcile(ctx, task.ID, ReconcileRequest{Outcome: "confirmed", Actor: "ana"}); !errors.As(err, &api) || api.Code != "effect_conflict" {
		t.Fatal(err)
	}
}

func TestAVerifierThatAnswersUnknownThreeTimesThenConfirmedMakesTheTaskSucceedWithoutASecondCall(t *testing.T) {
	ctx, client, w := setup(t)
	b := newBank(t)
	verify := w.queue + "-verify"
	check(t, client.ConfigureQueue(ctx, verify, QueueConfig{
		LeaseMs: 1000,
		Verifies: &Verifies{
			Resource: w.queue, FirstBackoffMs: 20, MaxBackoffMs: 100, MaxAttempts: 10, VerifyWithinMs: 60_000,
		},
	}))
	var asked atomic.Int32
	var askedFor atomic.Value
	v := NewWorker(client, verify)
	v.On(verify, func(ctx context.Context, e *Execution) (any, error) {
		var payload map[string]any
		check(t, e.Payload(&payload))
		askedFor.Store(fmt.Sprint(payload["resource"], "/", payload["key"]))
		if asked.Add(1) <= 3 {
			return map[string]any{"state": "unknown"}, nil
		}
		return map[string]any{"state": "confirmed", "outcome": "paid, says the bank"}, nil
	})
	start(t, v)
	w.On(w.queue, payHandler(w.queue, b.url+"/hang", b.url+"/pay"))
	start(t, w)
	key := payKey(t)
	task, err := client.Run(ctx, Request{Queue: w.queue, Payload: key})
	check(t, err)
	var got struct {
		State EffectState
		Value string
	}
	check(t, json.Unmarshal(task.Result, &got))
	if got.State != EffectConfirmed || got.Value != "paid, says the bank" || task.Attempt != 1 {
		t.Fatal(string(task.Result), task.Attempt)
	}
	if b.count(key) != 1 || asked.Load() != 4 || askedFor.Load() != w.queue+"/"+key {
		t.Fatal(b.count(key), asked.Load(), askedFor.Load())
	}
}
