package main

import (
	"context"
	"os"
	"time"

	"github.com/hatchet-dev/hatchet/pkg/client/rest"
	hatchet "github.com/hatchet-dev/hatchet/sdks/go"
)

// Hatchet: a unit is a standalone task, the three-step workflow is a DAG a -> b -> c, and
// fan-out children are standalone tasks started with RunMany from a parent task, which
// then waits for each result.
type hatchetSystem struct {
	c      *hatchet.Client
	step   *hatchet.StandaloneTask
	kid    *hatchet.StandaloneTask
	parent *hatchet.StandaloneTask
	wf3    *hatchet.Workflow
	since  time.Time
}

type fanIn struct {
	N    int `json:"n"`
	Base int `json:"base"`
}

func newHatchet(ctx context.Context) (System, error) {
	// HATCHET_CLIENT_TOKEN comes from the environment (see README.md).
	os.Setenv("HATCHET_CLIENT_TLS_STRATEGY", "none")
	os.Setenv("HATCHET_CLIENT_HOST_PORT", "localhost:7077")
	os.Setenv("HATCHET_CLIENT_LOG_LEVEL", "error")
	c, err := hatchet.NewClient()
	if err != nil {
		return nil, err
	}
	s := &hatchetSystem{c: c, since: time.Now().Add(-time.Minute)}
	run := func(ctx hatchet.Context, in item) (item, error) {
		record(in.I)
		return in, nil
	}
	// An idempotency key per unit, so a retried submit creates nothing twice.
	s.step = c.NewStandaloneTask("bench-step", run, hatchet.WithWorkflowIdempotency(hatchet.IdempotencyConfig{
		Expression: "string(input.i)", TTL: time.Hour}))
	s.kid = c.NewStandaloneTask("bench-kid", run)
	s.wf3 = c.NewWorkflow("bench-three")
	a := s.wf3.NewTask("a", run)
	b := s.wf3.NewTask("b", run, hatchet.WithParents(a))
	s.wf3.NewTask("c", run, hatchet.WithParents(b))
	s.parent = c.NewStandaloneTask("bench-parent", func(ctx hatchet.Context, in fanIn) (fanIn, error) {
		inputs := make([]hatchet.RunManyOpt, in.N)
		for i := range in.N {
			inputs[i] = hatchet.RunManyOpt{Input: item{in.Base + i}}
		}
		refs, err := s.kid.RunMany(ctx, inputs)
		if err != nil {
			return in, err
		}
		// Wait for every child at once: one result subscription each.
		errs := make(chan error, len(refs))
		for i := range refs {
			go func() {
				_, err := refs[i].ResultWithContext(ctx)
				errs <- err
			}()
		}
		for range refs {
			if err := <-errs; err != nil {
				return in, err
			}
		}
		return in, nil
	}, hatchet.WithExecutionTimeout(30*time.Minute))
	// Runs of a task can only be created once a worker registered it: register them now,
	// with a worker that stops at once, so the submit phase has no worker running.
	reg, err := c.NewWorker("bench-register", hatchet.WithWorkflows(s.step, s.kid, s.parent, s.wf3), hatchet.WithSlots(1))
	if err != nil {
		return nil, err
	}
	stop, err := reg.Start()
	if err != nil {
		return nil, err
	}
	time.Sleep(3 * time.Second)
	if err := stop(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *hatchetSystem) Containers() (string, string) {
	return "lightkeel-compare-hatchet-1", "lightkeel-compare-hatchet-db-1"
}

func (s *hatchetSystem) StartWorkers(ctx context.Context, slots int) error {
	w, err := s.c.NewWorker("bench", hatchet.WithWorkflows(s.step, s.kid, s.parent, s.wf3), hatchet.WithSlots(slots))
	if err != nil {
		return err
	}
	_, err = w.Start()
	return err
}

func (s *hatchetSystem) Submit(ctx context.Context, i int) error {
	_, err := s.step.RunNoWait(ctx, item{i})
	if _, dup := hatchet.IsIdempotencyCollisionError(err); dup {
		return nil
	}
	return err
}

func (s *hatchetSystem) Run3(ctx context.Context, i int) error {
	_, err := s.wf3.Run(ctx, item{i})
	return err
}

func (s *hatchetSystem) Outstanding(ctx context.Context) (int, error) {
	statuses := []rest.V1TaskStatus{rest.V1TaskStatusQUEUED, rest.V1TaskStatusRUNNING}
	limit := int64(1)
	r, err := s.c.Runs().List(ctx, rest.V1WorkflowRunListParams{Since: s.since, Statuses: &statuses, Limit: &limit, OnlyTasks: true})
	if err != nil {
		return 0, err
	}
	return len(r.Rows), nil
}

func (s *hatchetSystem) FanOut(ctx context.Context, n int) error {
	_, err := s.parent.Run(ctx, fanIn{N: n, Base: fanBase})
	return err
}
