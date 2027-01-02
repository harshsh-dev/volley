package lightkeel

import (
	"context"
	"net/http"
	"net/url"
	"testing"
	"time"
)

func TestFailuresReportedByAHandlerOpenTheCircuitAndTheNextTaskWaits(t *testing.T) {
	ctx, client, w := setup(t)
	resource := w.queue + "-bank"
	check(t, client.call(ctx, http.MethodPut, "/v1/resources/"+url.PathEscape(resource), "", map[string]any{
		"breaker": map[string]any{"failure_percent": 50, "min_calls": 2, "open_ms": 60_000},
	}, nil))
	check(t, client.ConfigureQueue(ctx, w.queue, QueueConfig{Resource: resource, LeaseMs: 1000, MaxAttempts: 3}))
	w.On(w.queue, func(ctx context.Context, e *Execution) (any, error) {
		e.DownstreamOK(ctx, resource)
		e.DownstreamFailed(ctx, resource)
		e.DownstreamFailed(ctx, resource)
		return "done", nil
	})
	start(t, w)
	if _, err := client.Run(ctx, Request{Queue: w.queue}); err != nil {
		t.Fatal(err)
	}
	var view struct {
		Circuit struct {
			State  string `json:"state"`
			Calls  int    `json:"calls"`
			Failed int    `json:"failed"`
		} `json:"circuit"`
	}
	check(t, client.call(ctx, http.MethodGet, "/v1/resources/"+url.PathEscape(resource), "", nil, &view))
	// 1 of 2 failed opened it; a report while it is open counts for nothing.
	if view.Circuit.State != "open" || view.Circuit.Calls != 2 || view.Circuit.Failed != 1 {
		t.Fatalf("%+v", view)
	}
	// The next task waits, using up no attempt.
	next, err := client.Submit(ctx, Request{Queue: w.queue})
	check(t, err)
	time.Sleep(300 * time.Millisecond)
	got, err := client.Get(ctx, next.ID)
	check(t, err)
	if got.State != Queued || got.Attempt != 0 {
		t.Fatalf("%+v", got)
	}
	_, err = client.Cancel(context.Background(), next.ID)
	check(t, err)
}
