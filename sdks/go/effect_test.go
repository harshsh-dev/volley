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
func payHandler(urls ...string) Handler {
	return func(ctx context.Context, e *Execution) (any, error) {
		var key string
		if err := e.Input(&key); err != nil {
			return nil, Fatal(err)
		}
		target := urls[min(e.Attempt, len(urls))-1]
		got, err := e.Effect(ctx, "payments", key, func(ctx context.Context, call *EffectCall) (Decided, error) {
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

func effectState(t *testing.T, ctx context.Context, client *Client, key string) EffectState {
	t.Helper()
	e, err := client.Effect(ctx, "payments", key)
	check(t, err)
	if e == nil {
		return ""
	}
	return e.State
}

func TestAConfirmedCallIsMadeOnceForAllTasksOfItsOccurrence(t *testing.T) {
	ctx, client, w := setup(t)
	b := newBank(t)
	w.On(w.queue, payHandler(b.url+"/pay"))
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
	if s := effectState(t, ctx, client, key); s != EffectConfirmed {
		t.Fatal(s)
	}
}

func TestAFailureBeforeSendingIsRetriedAndPaysOnce(t *testing.T) {
	ctx, client, w := setup(t)
	b := newBank(t)
	w.On(w.queue, payHandler("fail", b.url+"/pay"))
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
	w.On(w.queue, payHandler(closedURL(t)+"/pay", b.url+"/pay"))
	start(t, w)
	key := payKey(t)
	task, err := client.Run(ctx, Request{Queue: w.queue, Payload: key})
	check(t, err)
	if task.Attempt != 2 || b.count(key) != 1 {
		t.Fatal(task.Attempt, b.count(key))
	}
}

func TestACallThatTimedOutAfterSendingIsNeverRepeated(t *testing.T) {
	ctx, client, w := setup(t)
	b := newBank(t)
	w.On(w.queue, payHandler(b.url+"/hang", b.url+"/pay"))
	start(t, w)
	key := payKey(t)
	task, err := client.Run(ctx, Request{Queue: w.queue, Payload: key})
	var failed *TaskFailedError
	if !errors.As(err, &failed) || task.Attempt != 1 || !strings.Contains(task.Error, "no known outcome") {
		t.Fatal(err, task)
	}
	if s := effectState(t, ctx, client, key); s != EffectSentUnknown {
		t.Fatal(s)
	}
	// Nor by another task for the same order.
	other, err := client.Run(ctx, Request{Queue: w.queue, Payload: key})
	if !errors.As(err, &failed) || !strings.Contains(other.Error, task.ID) {
		t.Fatal(err, other)
	}
	if b.count(key) != 1 {
		t.Fatal("paid", b.count(key), "times")
	}
}
