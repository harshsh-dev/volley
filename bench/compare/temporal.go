package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// Temporal: a unit is a workflow running one activity, the three-step workflow runs three
// activities in sequence, and fan-out children are child workflows running one activity.
type temporalSystem struct {
	c   client.Client
	run string // makes workflow ids unique across runs on the same server
}

const temporalQueue = "bench"

func newTemporal(ctx context.Context) (System, error) {
	c, err := client.Dial(client.Options{HostPort: "127.0.0.1:7233", Namespace: "default", Logger: quietLogger{}})
	if err != nil {
		return nil, err
	}
	return &temporalSystem{c: c, run: fmt.Sprint(time.Now().Unix())}, nil
}

func (s *temporalSystem) Containers() (string, string) {
	return "lightkeel-compare-temporal-1", "lightkeel-compare-temporal-db-1"
}

func StepActivity(ctx context.Context, i int) error {
	record(i)
	return nil
}

var actOpts = workflow.ActivityOptions{
	StartToCloseTimeout: 30 * time.Second,
	RetryPolicy:         &temporal.RetryPolicy{InitialInterval: 100 * time.Millisecond},
}

func OneStep(ctx workflow.Context, i int) error {
	return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, actOpts), StepActivity, i).Get(ctx, nil)
}

func ThreeSteps(ctx workflow.Context, i int) error {
	ctx = workflow.WithActivityOptions(ctx, actOpts)
	for range 3 {
		if err := workflow.ExecuteActivity(ctx, StepActivity, i).Get(ctx, nil); err != nil {
			return err
		}
	}
	return nil
}

// Parent runs n one-step children as a tree, as Temporal advises for large fan-outs: above 1,000 it
// starts sub-parents of up to 1,000 children each. Flat, 10,000 children fail twice over: one
// workflow task starting them all makes a database update of 70,000 parameters (PostgreSQL allows
// 65,535), and the parent's history passes the 51,200-event limit, so Temporal terminates it.
func Parent(ctx workflow.Context, n int, base int) error {
	const per = 1000
	var futures []workflow.ChildWorkflowFuture
	if n > per {
		for from := 0; from < n; from += per {
			futures = append(futures, workflow.ExecuteChildWorkflow(ctx, Parent, min(per, n-from), base+from))
		}
	} else {
		for i := range n {
			futures = append(futures, workflow.ExecuteChildWorkflow(ctx, OneStep, base+i))
		}
	}
	for _, f := range futures {
		if err := f.Get(ctx, nil); err != nil {
			return err
		}
	}
	return nil
}

func (s *temporalSystem) StartWorkers(ctx context.Context, slots int) error {
	w := worker.New(s.c, temporalQueue, worker.Options{
		MaxConcurrentActivityExecutionSize:     slots,
		MaxConcurrentWorkflowTaskExecutionSize: slots,
		// More pollers than the defaults (2 each), for throughput.
		MaxConcurrentActivityTaskPollers: 32,
		MaxConcurrentWorkflowTaskPollers: 32,
	})
	w.RegisterWorkflow(OneStep)
	w.RegisterWorkflow(ThreeSteps)
	w.RegisterWorkflow(Parent)
	w.RegisterActivity(StepActivity)
	return w.Start()
}

func (s *temporalSystem) start(ctx context.Context, id string, wf any, args ...any) (client.WorkflowRun, error) {
	return s.c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id + "-" + s.run, TaskQueue: temporalQueue}, wf, args...)
}

func (s *temporalSystem) Submit(ctx context.Context, i int) error {
	// The workflow id makes a retried start create nothing twice.
	_, err := s.start(ctx, fmt.Sprintf("one-%d", i), OneStep, i)
	var started *serviceerror.WorkflowExecutionAlreadyStarted
	if errors.As(err, &started) {
		return nil
	}
	return err
}

func (s *temporalSystem) Run3(ctx context.Context, i int) error {
	r, err := s.start(ctx, fmt.Sprintf("three-%d", i), ThreeSteps, i)
	if err != nil {
		return err
	}
	return r.Get(ctx, nil)
}

func (s *temporalSystem) Outstanding(ctx context.Context) (int, error) {
	r, err := s.c.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
		Namespace: "default", Query: "WorkflowType='OneStep' AND ExecutionStatus='Running'"})
	if err != nil {
		return 0, err
	}
	return int(r.Count), nil
}

func (s *temporalSystem) FanOut(ctx context.Context, n int) error {
	r, err := s.start(ctx, "parent", Parent, n, fanBase)
	if err != nil {
		return err
	}
	return r.Get(ctx, nil)
}

type quietLogger struct{}

func (quietLogger) Debug(string, ...any) {}
func (quietLogger) Info(string, ...any)  {}
func (quietLogger) Warn(string, ...any)  {}
func (quietLogger) Error(string, ...any) {}
