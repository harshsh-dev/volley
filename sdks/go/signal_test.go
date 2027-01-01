package lightkeel

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestASignalWakesAWaitingHandler(t *testing.T) {
	ctx, client, w := setup(t)
	var mu sync.Mutex
	runs, charges := 0, 0
	// Holds the task open after it took the signal, until the repeat has been sent.
	repeated := make(chan struct{})
	w.On(w.queue, func(ctx context.Context, e *Execution) (any, error) {
		mu.Lock()
		runs++
		mu.Unlock()
		if _, err := SubBlock(ctx, e, "charge", func(string) (string, error) {
			mu.Lock()
			charges++
			mu.Unlock()
			return "ok", nil
		}); err != nil {
			return nil, err
		}
		got, err := e.AwaitSignal(ctx, "approval", "approve", 30*time.Second)
		if err != nil {
			return nil, err
		}
		var p struct{ By string }
		if err := got.Payload(&p); err != nil {
			return nil, err
		}
		select {
		case <-repeated:
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
		return []any{p.By, got.ID, got.Name, got.SentAtMs > 0}, nil
	})
	start(t, w)
	task, err := client.Submit(ctx, Request{Queue: w.queue})
	check(t, err)
	for task.AwaitingSignal != "approve" {
		time.Sleep(50 * time.Millisecond)
		task, err = client.Get(ctx, task.ID)
		check(t, err)
	}
	if task.State != Sleeping {
		t.Fatal(task.State)
	}
	accepted, err := client.Signal(ctx, task.ID, SignalRequest{ID: "s-1", Name: "approve", Payload: map[string]string{"by": "ana"}})
	check(t, err)
	again, err := client.Signal(ctx, task.ID, SignalRequest{ID: "s-1", Name: "approve", Payload: map[string]string{"by": "bo"}})
	check(t, err)
	close(repeated)
	if !accepted || again {
		t.Fatal("a repeat should be dropped", accepted, again)
	}
	for !task.State.Done() {
		time.Sleep(50 * time.Millisecond)
		task, err = client.Get(ctx, task.ID)
		check(t, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if string(task.Result) != `["ana","s-1","approve",true]` || runs != 2 || charges != 1 || task.AwaitingSignal != "" {
		t.Fatal(string(task.Result), runs, charges, task.AwaitingSignal)
	}
	_, err = client.Signal(ctx, task.ID, SignalRequest{ID: "s-2", Name: "approve"})
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 409 || apiErr.Code != "task_ended" {
		t.Fatal(err)
	}
}

func TestASignalSentBeforeTheWaitIsTakenAtOnce(t *testing.T) {
	ctx, client, w := setup(t)
	gate := make(chan struct{})
	w.On(w.queue, func(ctx context.Context, e *Execution) (any, error) {
		<-gate
		first, err := e.AwaitSignal(ctx, "first", "go", 500*time.Millisecond)
		if err != nil {
			return nil, err
		}
		second, err := e.AwaitSignal(ctx, "second", "go", 500*time.Millisecond)
		if err != nil {
			return nil, err
		}
		return []any{first.RawPayload, second == nil}, nil
	})
	start(t, w)
	task, err := client.Submit(ctx, Request{Queue: w.queue})
	check(t, err)
	_, err = client.Signal(ctx, task.ID, SignalRequest{ID: "early", Name: "go", Payload: 7})
	check(t, err)
	_, err = client.Signal(ctx, task.ID, SignalRequest{ID: "unrelated", Name: "other", Payload: 8})
	check(t, err)
	close(gate)
	for !task.State.Done() {
		time.Sleep(50 * time.Millisecond)
		task, err = client.Get(ctx, task.ID)
		check(t, err)
	}
	if string(task.Result) != `[7,true]` {
		t.Fatal(task.State, string(task.Result), task.Error)
	}
}

func TestSignalOutcomeReadsOnlyWhatAWaitRecorded(t *testing.T) {
	got, ok := signalOutcome(json.RawMessage(`{"signal":{"id":"a","name":"go","payload":[1],"sent_at_ms":5}}`))
	if !ok || got == nil || got.ID != "a" || got.Name != "go" || string(got.RawPayload) != "[1]" || got.SentAtMs != 5 {
		t.Fatal(got, ok)
	}
	if got, ok := signalOutcome(json.RawMessage(`{"timed_out":true}`)); !ok || got != nil {
		t.Fatal(got, ok)
	}
	for _, other := range []string{
		`{"wake_at_ms":1}`,
		`{"timed_out":false}`,
		`{"signal":null}`,
		`{"signal":"go"}`,
		`{"signal":{"id":"a","name":"go","sent_at_ms":5},"timed_out":true}`,
		`{}`,
		`[1]`,
		`"ok"`,
		`null`,
	} {
		if got, ok := signalOutcome(json.RawMessage(other)); ok || got != nil {
			t.Fatal(other, got, ok)
		}
	}
}
