package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	volley "github.com/harshsh-dev/volley/sdks/go"
)

// Volley, through its Go SDK. The Go SDK has no child tasks yet, so the fan-out
// parent uses the HTTP API (spawn, await) directly.
type volleySystem struct {
	base   string
	client *volley.Client
	http   *http.Client
}

const (
	volleyStep   = "bench-step"
	volleyWF     = "bench-wf"
	volleyKids   = "bench-kids"
	volleyParent = "bench-parent"
)

func newVolley(ctx context.Context) (System, error) {
	s := &volleySystem{base: "http://127.0.0.1:18080", http: &http.Client{Timeout: 60 * time.Second}}
	s.client = volley.NewClient(s.base)
	for _, q := range []string{volleyStep, volleyWF, volleyKids, volleyParent} {
		if err := s.client.ConfigureQueue(ctx, q, volley.QueueConfig{MaxRunning: 100_000}); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *volleySystem) Containers() (string, string) {
	return "volley-compare-volley-1", "volley-compare-volley-db-1"
}

type item struct {
	I int `json:"i"`
}

func (s *volleySystem) StartWorkers(ctx context.Context, slots int) error {
	step := func(_ context.Context, e *volley.Execution) (any, error) {
		var it item
		if err := e.Input(&it); err != nil {
			return nil, err
		}
		record(it.I)
		return nil, nil
	}
	for _, q := range []struct {
		queue  string
		blocks []string
	}{{volleyStep, []string{volleyStep}}, {volleyWF, []string{"a", "b", "c"}}, {volleyKids, []string{volleyKids}}} {
		w := volley.NewWorker(s.client, q.queue)
		w.Concurrency = slots
		for _, b := range q.blocks {
			w.On(b, step)
		}
		go func() { _ = w.Run(ctx) }()
	}
	go s.parents(ctx)
	return nil
}

func (s *volleySystem) Submit(ctx context.Context, i int) error {
	// A key per unit, so a retry across a crash creates nothing twice (the SDK always sends
	// one; kept only as long as the task, as the SDK's own).
	zero := int64(0)
	_, err := s.client.Submit(ctx, volley.Request{Queue: volleyStep, Payload: item{i},
		IdempotencyKey: fmt.Sprintf("u%d", i), IdempotencyTTLMs: &zero})
	return err
}

func (s *volleySystem) Run3(ctx context.Context, i int) error {
	_, err := s.client.Run(ctx, volley.Request{Queue: volleyWF, Payload: item{i},
		Plan: volley.Sequence(volley.Block("a"), volley.Block("b"), volley.Block("c"))})
	return err
}

func (s *volleySystem) Outstanding(ctx context.Context) (int, error) {
	var raw map[string]any
	if err := s.do(ctx, "GET", "/v1/queues/"+volleyStep, nil, &raw); err != nil {
		return 0, err
	}
	n := 0
	for _, k := range []string{"running", "ready", "key_blocked", "retry_wait", "sleeping", "paged"} {
		if v, ok := raw[k].(float64); ok {
			n += int(v)
		}
	}
	return n, nil
}

// FanOut submits a parent; parents() runs it: spawn n children in calls of 1,000, await all.
func (s *volleySystem) FanOut(ctx context.Context, n int) error {
	t, err := s.client.Run(ctx, volley.Request{Queue: volleyParent, Payload: map[string]int{"n": n}})
	if err != nil {
		return err
	}
	if t.State != volley.Succeeded {
		return fmt.Errorf("parent ended %s", t.State)
	}
	return nil
}

// parents is a worker for the parent queue over the HTTP API.
func (s *volleySystem) parents(ctx context.Context) {
	for ctx.Err() == nil {
		var polled struct {
			Tasks []struct {
				ID         string          `json:"id"`
				LeaseToken uint64          `json:"lease_token"`
				Payload    json.RawMessage `json:"payload"`
			} `json:"tasks"`
		}
		if err := s.do(ctx, "POST", "/v1/workers/poll", map[string]any{
			"queue": volleyParent, "worker_id": "bench-parents", "max_tasks": 1, "wait_ms": 1000}, &polled); err != nil {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		for _, t := range polled.Tasks {
			go s.parent(ctx, t.ID, t.LeaseToken, t.Payload)
		}
	}
}

func (s *volleySystem) parent(ctx context.Context, id string, token uint64, payload json.RawMessage) {
	var in struct{ N int }
	_ = json.Unmarshal(payload, &in)
	for start := 0; start < in.N; start += 1000 {
		end := min(start+1000, in.N)
		kids := make([]map[string]any, 0, end-start)
		for i := start; i < end; i++ {
			kids = append(kids, map[string]any{"queue": volleyKids, "payload": item{fanBase + i}})
		}
		body := map[string]any{"lease_token": token, "group": "kids", "start": start, "children": kids}
		if err := retry(ctx, func() error { return s.do(ctx, "POST", "/v1/tasks/"+id+"/spawn", body, nil) }); err != nil {
			return
		}
	}
	var ack struct {
		Group struct {
			Outcome *string `json:"outcome"`
		} `json:"group"`
	}
	if err := s.do(ctx, "POST", "/v1/tasks/"+id+"/await", map[string]any{"lease_token": token, "group": "kids"}, &ack); err != nil {
		return
	}
	if ack.Group.Outcome == nil {
		return // waits without a worker; polled again once the children are done
	}
	_ = s.do(ctx, "POST", "/v1/tasks/"+id+"/complete", map[string]any{"lease_token": token,
		"outcome": map[string]any{"status": "success", "result": *ack.Group.Outcome}}, nil)
}

func (s *volleySystem) do(ctx context.Context, method, path string, in, out any) error {
	var body *bytes.Reader
	if in != nil {
		b, _ := json.Marshal(in)
		body = bytes.NewReader(b)
	} else {
		body = bytes.NewReader(nil)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.base+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("content-type", "application/json")
	res, err := s.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode >= 300 {
		return fmt.Errorf("%s %s: %s", method, path, res.Status)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(res.Body).Decode(out)
}
