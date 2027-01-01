package lightkeel

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"
)

func ids(page *TaskPage) []string {
	out := []string{}
	for _, t := range page.Tasks {
		out = append(out, t.ID)
	}
	return out
}

func TestLabelsFindTasks(t *testing.T) {
	ctx, client, w := setup(t)
	batch := fmt.Sprintf("b%d", time.Now().UnixNano())
	a, err := client.Submit(ctx, Request{Queue: w.queue, IdempotencyKey: batch + "-a",
		Labels: map[string]string{"batch": batch, "customer": "acme"}})
	check(t, err)
	time.Sleep(5 * time.Millisecond)
	b, err := client.Submit(ctx, Request{Queue: w.queue, Labels: map[string]string{"batch": batch, "customer": "other"}})
	check(t, err)
	got, err := client.Get(ctx, a.ID)
	check(t, err)
	if !reflect.DeepEqual(got.Labels, map[string]string{"batch": batch, "customer": "acme"}) {
		t.Fatalf("labels %v", got.Labels)
	}

	list := func(f TaskFilter) *TaskPage {
		t.Helper()
		page, err := client.Tasks(ctx, f)
		check(t, err)
		return page
	}
	byBatch := map[string]string{"batch": batch}
	if page := list(TaskFilter{Labels: byBatch}); !reflect.DeepEqual(ids(page), []string{b.ID, a.ID}) || page.Next != "" {
		t.Fatalf("by batch: %v next %q", ids(page), page.Next)
	}
	first := list(TaskFilter{Queue: w.queue, States: []State{Queued},
		Labels: map[string]string{"batch": batch, "customer": "acme"}})
	if !reflect.DeepEqual(ids(first), []string{a.ID}) {
		t.Fatalf("acme: %v", ids(first))
	}
	s := first.Tasks[0]
	if s.Labels["customer"] != "acme" || s.IdempotencyKey != batch+"-a" || s.Graph || s.FinishedAtMs != 0 {
		t.Fatalf("summary %+v", s)
	}
	if page := list(TaskFilter{IdempotencyPrefix: batch}); !reflect.DeepEqual(ids(page), []string{a.ID}) {
		t.Fatalf("by key: %v", ids(page))
	}
	if page := list(TaskFilter{Labels: byBatch, States: []State{Failed, Expired}}); len(page.Tasks) != 0 {
		t.Fatalf("failed: %v", ids(page))
	}
	one := list(TaskFilter{Labels: byBatch, Limit: 1})
	rest := list(TaskFilter{Labels: byBatch, Limit: 1, After: one.Next})
	if !reflect.DeepEqual(ids(one), []string{b.ID}) || !reflect.DeepEqual(ids(rest), []string{a.ID}) {
		t.Fatalf("pages: %v then %v", ids(one), ids(rest))
	}
	since := list(TaskFilter{Labels: byBatch, SinceMs: s.CreatedAtMs + 1})
	until := list(TaskFilter{Labels: byBatch, UntilMs: s.CreatedAtMs + 1})
	if !reflect.DeepEqual(ids(since), []string{b.ID}) || !reflect.DeepEqual(ids(until), []string{a.ID}) {
		t.Fatalf("since %v until %v", ids(since), ids(until))
	}
	_, err = client.Tasks(ctx, TaskFilter{States: []State{"asleep"}})
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 400 {
		t.Fatalf("bad state: %v", err)
	}
}
