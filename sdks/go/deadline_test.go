package lightkeel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

// longLease gives the worker's queue leases of 30 s: heartbeats every 10 s, so only the
// worker's own deadline can stop a handler in the time these tests wait.
func longLease(t *testing.T, ctx context.Context, client *Client, w *Worker) {
	t.Helper()
	config := QueueConfig{RetryBackoffMs: 10, LeaseMs: 30_000, MaxAttempts: 1}
	check(t, client.ConfigureQueue(ctx, w.queue, config))
}

func TestTimeoutForKeepsCallsInsideTheAttempt(t *testing.T) {
	var e Execution
	if _, ok := e.Deadline(); ok {
		t.Fatal("no limit, no deadline")
	}
	if got, err := e.TimeoutFor(time.Minute); got != time.Minute || err != nil {
		t.Fatal(got, err)
	}
	e.deadline = time.Now().Add(10 * time.Second)
	if got, _ := e.TimeoutFor(time.Second); got != time.Second {
		t.Fatal("a shorter timeout stays:", got)
	}
	got, _ := e.TimeoutFor(time.Minute)
	if got > 10*time.Second-CallMargin || got < 9*time.Second {
		t.Fatal("cut to the time left less the margin:", got)
	}
	e.deadline = time.Now().Add(CallMargin / 2)
	if _, err := e.TimeoutFor(time.Second); err == nil || !strings.Contains(err.Error(), "not enough time left") {
		t.Fatal(err)
	}
	e.deadline = time.Now().Add(-time.Second)
	if left, ok := e.Remaining(); left != 0 || !ok {
		t.Fatal("never below 0:", left, ok)
	}
	req, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:1/never", nil)
	if _, err := e.Do(req, time.Second); err == nil || !strings.Contains(err.Error(), "not enough time left") {
		t.Fatal("no call is made without time for it:", err)
	}
}

func TestDoSaysWhenItCannotConnect(t *testing.T) {
	e := Execution{deadline: time.Now().Add(5 * time.Second)}
	req, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:1/x", nil)
	_, err := e.Do(req, time.Second)
	if err == nil || !strings.HasPrefix(err.Error(), "GET http://127.0.0.1:1/x: could not connect") {
		t.Fatal(err)
	}
	var f *fatalError
	if errors.As(err, &f) {
		t.Fatal("retried, not fatal")
	}
}

func TestTheHandlerSeesItsDeadline(t *testing.T) {
	ctx, client, w := setup(t)
	w.On(w.queue, func(ctx context.Context, e *Execution) (any, error) {
		at, ok := e.Deadline()
		end, hasEnd := ctx.Deadline()
		if ok != hasEnd || !at.Equal(end) {
			return nil, Fatal(fmt.Errorf("ctx ends at %v, the attempt at %v", end, at))
		}
		left, _ := e.Remaining()
		return map[string]any{"limited": ok, "left_ms": left.Milliseconds()}, nil
	})
	start(t, w)
	run := func(r Request) map[string]any {
		r.Queue = w.queue
		task, err := client.Run(ctx, r)
		check(t, err)
		var got map[string]any
		check(t, json.Unmarshal(task.Result, &got))
		return got
	}
	if got := run(Request{}); got["limited"] != false {
		t.Fatal(got)
	}
	if got := run(Request{TimeoutMs: 5000}); got["left_ms"].(float64) < 4500 || got["left_ms"].(float64) > 5000 {
		t.Fatal(got)
	}
	if got := run(Request{TimeoutMs: 5000, MaxDurationMs: 2000}); got["left_ms"].(float64) < 1500 || got["left_ms"].(float64) > 2000 {
		t.Fatal("the earlier limit:", got)
	}
}

func TestAHungHandlerIsStoppedAtItsDeadline(t *testing.T) {
	ctx, client, w := setup(t)
	longLease(t, ctx, client, w)
	stopped := make(chan error, 1)
	var ran time.Duration
	w.On(w.queue, func(ctx context.Context, _ *Execution) (any, error) {
		began := time.Now()
		<-ctx.Done()
		ran = time.Since(began)
		stopped <- context.Cause(ctx)
		return nil, ctx.Err()
	})
	start(t, w)
	task, err := client.Run(ctx, Request{Queue: w.queue, TimeoutMs: 1000})
	var failed *TaskFailedError
	if !errors.As(err, &failed) || !strings.Contains(task.Error, "timeout_ms (1000 ms)") {
		t.Fatal(err, task)
	}
	if cause := <-stopped; !errors.Is(cause, ErrTimedOut) {
		t.Fatal(cause)
	}
	if ran < 900*time.Millisecond || ran > 1500*time.Millisecond {
		t.Fatal("stopped after", ran, "; the deadline was 1 s")
	}
}

func TestACallNeverOutlivesTheAttempt(t *testing.T) {
	ctx, client, w := setup(t)
	longLease(t, ctx, client, w)
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	t.Cleanup(func() { silent.Close() })
	go func() {
		var held []net.Conn
		for {
			c, err := silent.Accept()
			if err != nil {
				for _, c := range held {
					c.Close()
				}
				return
			}
			held = append(held, c)
		}
	}()
	target := "http://" + silent.Addr().String() + "/pay"
	type ended struct {
		err  error
		took time.Duration
	}
	call := make(chan ended, 1)
	w.On(w.queue, func(ctx context.Context, e *Execution) (any, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, nil)
		if err != nil {
			return nil, Fatal(err)
		}
		began := time.Now()
		_, err = e.Do(req, time.Minute)
		call <- ended{err, time.Since(began)}
		return nil, Fatal(err)
	})
	start(t, w)
	task, err := client.Run(ctx, Request{Queue: w.queue, TimeoutMs: 1000})
	var failed *TaskFailedError
	if !errors.As(err, &failed) {
		t.Fatal(err, task)
	}
	got := <-call
	if !strings.HasPrefix(got.err.Error(), "POST "+target+": timed out after ") {
		t.Fatal(got.err)
	}
	if got.took < 800*time.Millisecond || got.took >= time.Second {
		t.Fatal("the call took", got.took)
	}
	// On a loaded machine the report can lose the race against the attempt's deadline; then
	// the orchestrator's timeout is recorded instead, which is also correct.
	if task.Error != got.err.Error() && !strings.Contains(task.Error, "timeout_ms (1000 ms)") {
		t.Fatal(task.Error)
	}
}

func TestAWorkerCutOffFromTheOrchestratorStopsItsHandler(t *testing.T) {
	ctx, client, w := setup(t)
	// The worker talks through a proxy that refuses every heartbeat.
	orch, err := url.Parse(strings.Split(os.Getenv("ORCH_URL"), ",")[0])
	check(t, err)
	forward := httputil.NewSingleHostReverseProxy(orch)
	proxy := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/heartbeat") {
			http.Error(rw, "cut off", http.StatusServiceUnavailable)
			return
		}
		forward.ServeHTTP(rw, r)
	}))
	t.Cleanup(proxy.Close)
	w.client = NewClient(proxy.URL, WithToken(os.Getenv("API_TOKEN")))

	stopped := make(chan error, 1)
	var ran time.Duration
	w.On(w.queue, func(ctx context.Context, _ *Execution) (any, error) {
		began := time.Now()
		<-ctx.Done()
		ran = time.Since(began)
		stopped <- context.Cause(ctx)
		return nil, ctx.Err()
	})
	start(t, w)
	_, err = client.Submit(ctx, Request{Queue: w.queue})
	check(t, err)
	select {
	case cause := <-stopped:
		if !errors.Is(cause, ErrLeaseLost) {
			t.Fatal(cause)
		}
	case <-ctx.Done():
		t.Fatal("the handler ran on without a lease")
	}
	if ran < 800*time.Millisecond || ran > 1600*time.Millisecond {
		t.Fatal("stopped after", ran, "; the lease is 1 s, and the worker stops with a tenth left")
	}
}

func TestATimedOutAttemptIsRetriedOnceItsHandlerStops(t *testing.T) {
	ctx, client, w := setup(t)
	// Leases of 30 s: unless the worker says it stopped, the retry waits for them.
	config := QueueConfig{RetryBackoffMs: 10, LeaseMs: 30_000, MaxAttempts: 2}
	check(t, client.ConfigureQueue(ctx, w.queue, config))
	var firstEnded time.Time
	w.On(w.queue, func(ctx context.Context, e *Execution) (any, error) {
		if e.Attempt == 1 {
			<-ctx.Done()
			firstEnded = time.Now()
			return nil, ctx.Err()
		}
		if firstEnded.IsZero() || time.Now().Before(firstEnded) {
			return nil, Fatal(errors.New("the retry started before the first attempt stopped"))
		}
		return e.Attempt, nil
	})
	start(t, w)
	began := time.Now()
	task, err := client.Run(ctx, Request{Queue: w.queue, TimeoutMs: 1000})
	check(t, err)
	if string(task.Result) != "2" {
		t.Fatal(task)
	}
	if took := time.Since(began); took > 4*time.Second {
		t.Fatal("the retry waited for the lease:", took)
	}
}
