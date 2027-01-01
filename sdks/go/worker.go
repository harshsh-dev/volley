package lightkeel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"time"
)

// Handler runs one execution. Its result is encoded as JSON.
//
// ctx is cancelled when the task is cancelled, when the lease is lost and, with the cause
// ErrTimedOut, at the attempt's deadline (Execution.Deadline). An error is retried until
// the attempts run out, unless it is made with Fatal.
type Handler func(ctx context.Context, t *Execution) (any, error)

type fatalError struct{ err error }

func (e *fatalError) Error() string { return e.err.Error() }
func (e *fatalError) Unwrap() error { return e.err }

// Fatal marks an error for which trying again is useless.
func Fatal(err error) error { return &fatalError{err} }

// ErrLeaseLost means that another worker may run the execution now. Return it.
var ErrLeaseLost = errors.New("lease lost")

// ErrSleeping comes from Execution.Sleep once the execution sleeps, and from
// Execution.AwaitSignal once it waits. Return it: the worker then drops this attempt without
// reporting, and the handler runs again when the sleep or the wait is over.
var ErrSleeping = errors.New("sleeping")

// ErrTimedOut is the cause of the handler's context at the attempt's deadline: its
// timeout_ms, or the end of its max_duration_ms. The orchestrator records the timeout, so
// the worker does not report an error that the handler returns then.
var ErrTimedOut = errors.New("the attempt timed out")

// CallMargin is kept back from an outgoing call's timeout, so that the call fails before
// the attempt does and the handler can still report why.
const CallMargin = 50 * time.Millisecond

type checkpoint struct {
	Name   string          `json:"name"`
	Output json.RawMessage `json:"output"`
}

// Failure tells why the plan did not succeed.
type Failure struct {
	// Cancelled: the task was cancelled; otherwise a block failed.
	Cancelled bool          `json:"cancelled"`
	Error     string        `json:"error"`
	Blocks    []FailedBlock `json:"blocks"`
}

// FailedBlock started and did not succeed. Its work may be done in part or, if only the
// answer got lost, completely.
type FailedBlock struct {
	Name string `json:"name"`
	// State is failed or cancelled.
	State string `json:"state"`
	RunID string `json:"run_id"`
	// Attempts is how many times a worker took it. 0: it never ran.
	Attempts    int          `json:"attempts"`
	Error       string       `json:"error"`
	Checkpoints []checkpoint `json:"checkpoints"`
}

// IdempotencyKey is the key its sub-block ran with, to look up or reverse what it did.
func (b *FailedBlock) IdempotencyKey(name string) string { return b.RunID + ":" + name }

// SubBlock decodes the result of a sub-block. It returns false if that did not complete.
func (b *FailedBlock) SubBlock(name string, v any) (bool, error) {
	for _, c := range b.Checkpoints {
		if c.Name == name {
			return true, fatal(decode(c.Output, v), "saved sub-block "+name)
		}
	}
	return false, nil
}

// Execution is what a handler gets for one run of a block or plain task.
type Execution struct {
	// ID of this execution, the same on every attempt.
	ID    string `json:"id"`
	Queue string `json:"queue"`
	// Attempt is 1 for the first try.
	Attempt int `json:"attempt"`
	// Block is empty for a task without a plan.
	Block string `json:"block"`
	// FencingToken grows with every attempt. Systems that remember the largest one they
	// saw can refuse a worker that was given up.
	FencingToken uint64 `json:"lease_token"`
	// Traceparent of the submitter, to continue its trace.
	Traceparent string `json:"trace_context"`
	// Failure is set in the steps of Request.OnFailure: what went wrong.
	Failure *Failure `json:"failure"`

	RawPayload  json.RawMessage            `json:"payload"`
	RawInput    json.RawMessage            `json:"task_payload"`
	RawResults  map[string]json.RawMessage `json:"results"`
	ParentID    string                     `json:"parent_id"`
	LeaseMs     int64                      `json:"lease_ms"`
	Checkpoints []checkpoint               `json:"checkpoints"`
	// AttemptDeadlineMs and TotalDeadlineMs tell when this attempt, and all attempts
	// together, time out, in ms since the Unix epoch on the orchestrator's clock; 0 without
	// timeout_ms or max_duration_ms. Use Deadline: it does not depend on this machine's clock.
	AttemptDeadlineMs int64  `json:"attempt_deadline_ms"`
	TotalDeadlineMs   int64  `json:"total_deadline_ms"`
	DeadlineInMs      *int64 `json:"deadline_in_ms"`

	client *Client
	cancel context.CancelCauseFunc
	// deadline is when the attempt times out, on this machine's clock; zero without a limit.
	deadline time.Time
	calls    *http.Client
}

// Deadline is when this attempt times out: the earlier of its timeout_ms and the end of its
// max_duration_ms. ok is false without a time limit. The handler's context ends then.
func (e *Execution) Deadline() (deadline time.Time, ok bool) {
	return e.deadline, !e.deadline.IsZero()
}

// Remaining is the time left until Deadline, never less than 0. ok is false without a limit.
func (e *Execution) Remaining() (left time.Duration, ok bool) {
	if e.deadline.IsZero() {
		return 0, false
	}
	return max(time.Until(e.deadline), 0), true
}

// TimeoutFor is the timeout to give an outgoing call that would take own on its own: never
// longer than the time left, less CallMargin, so that the call ends before the attempt.
// It fails when less than the margin is left: then make no call.
func (e *Execution) TimeoutFor(own time.Duration) (time.Duration, error) {
	left, ok := e.Remaining()
	if !ok {
		return own, nil
	}
	if usable := left - CallMargin; usable > 0 {
		return min(own, usable), nil
	}
	return 0, fmt.Errorf("not enough time left in the attempt for the call: %d ms", left.Milliseconds())
}

// Do sends req with a timeout of at most timeout, cut to the time left in the attempt (see
// TimeoutFor). Build req with the handler's context, so that it also ends on cancel. An
// error says whether the call timed out or could not connect, and is retried.
func (e *Execution) Do(req *http.Request, timeout time.Duration) (*http.Response, error) {
	timeout, err := e.TimeoutFor(timeout)
	if err != nil {
		return nil, err
	}
	client := http.Client{Timeout: timeout}
	if e.calls != nil {
		client = *e.calls
		client.Timeout = timeout
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %s: %w", req.Method, req.URL.Redacted(), callFailure(err, timeout), err)
	}
	return resp, nil
}

func callFailure(err error, timeout time.Duration) string {
	var netErr net.Error
	var opErr *net.OpError
	switch {
	case errors.As(err, &netErr) && netErr.Timeout():
		return fmt.Sprintf("timed out after %d ms", timeout.Milliseconds())
	case errors.As(err, &opErr) && opErr.Op == "dial":
		return "could not connect"
	default:
		return "failed"
	}
}

// TaskID is the id of the task this block belongs to, or of the task itself.
func (e *Execution) TaskID() string {
	if e.ParentID != "" {
		return e.ParentID
	}
	return e.ID
}

// Input decodes what the task was submitted with.
func (e *Execution) Input(v any) error {
	if e.Block == "" {
		return e.Payload(v)
	}
	return fatal(decode(e.RawInput, v), "input")
}

// Payload decodes the block's own payload, or the task's if it has no plan.
func (e *Execution) Payload(v any) error { return fatal(decode(e.RawPayload, v), "payload") }

// Result decodes the result of an earlier block.
func (e *Execution) Result(block string, v any) error {
	raw, ok := e.RawResults[block]
	if !ok {
		return Fatal(fmt.Errorf("block %q has no result yet", block))
	}
	return fatal(decode(raw, v), "result of "+block)
}

// fatal: what does not decode now will not decode the next time either.
func fatal(err error, what string) error {
	if err == nil {
		return nil
	}
	return Fatal(fmt.Errorf("%s: %w", what, err))
}

// IdempotencyKey is the same on every attempt. Pass it to the system you call.
func (e *Execution) IdempotencyKey(name string) string { return e.ID + ":" + name }

// SubBlock runs a step whose result is saved before it returns. If an earlier attempt
// finished it, the saved result is returned and run is not called.
//
// run gets an idempotency key, because it can run twice if the worker dies before the
// result is saved. Sub-blocks of one execution run one after another.
func SubBlock[T any](ctx context.Context, e *Execution, name string, run func(key string) (T, error)) (T, error) {
	var out T
	for _, c := range e.Checkpoints {
		if c.Name == name {
			return out, fatal(decode(c.Output, &out), "saved sub-block "+name)
		}
	}
	out, err := run(e.IdempotencyKey(name))
	if err != nil {
		return out, err
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return out, fatal(err, "sub-block "+name)
	}
	body := map[string]any{"lease_token": e.FencingToken, "name": name, "output": json.RawMessage(raw)}
	backoff := 100 * time.Millisecond
	for try := 1; ; try++ {
		err = e.post(ctx, "checkpoint", body, nil)
		if err == nil {
			e.Checkpoints = append(e.Checkpoints, checkpoint{name, raw})
			return out, nil
		}
		if leaseLost(err) {
			e.cancel(ErrLeaseLost)
			return out, ErrLeaseLost
		}
		if rejected(err) {
			return out, fatal(err, "sub-block "+name)
		}
		if try == 5 || !sleep(ctx, backoff) {
			return out, fmt.Errorf("could not save sub-block %s: %w", name, err)
		}
		backoff *= 2
	}
}

// Sleep sleeps durably, holding no worker: the orchestrator ends this attempt and runs the
// handler again from the start once d has passed, also across restarts of the orchestrator
// or the worker. It returns ErrSleeping; return that from the handler.
//
//	if err := e.Sleep(ctx, "cool-down", 10*time.Minute); err != nil {
//		return nil, err
//	}
//
// When the handler runs again this sleep is recorded under name and Sleep returns nil at
// once, so put work that must not repeat before it into sub-blocks. Names are shared with
// sub-blocks. A sleep does not use up an attempt, and the execution keeps its concurrency
// key while it sleeps.
func (e *Execution) Sleep(ctx context.Context, name string, d time.Duration) error {
	for _, c := range e.Checkpoints {
		if c.Name == name {
			return nil
		}
	}
	body := map[string]any{"lease_token": e.FencingToken, "name": name, "duration_ms": max(d.Milliseconds(), 1)}
	backoff := 100 * time.Millisecond
	for try := 1; ; try++ {
		err := e.post(ctx, "sleep", body, nil)
		// A lost lease may also be a lost answer to an earlier try that did put it to sleep.
		if err == nil || leaseLost(err) {
			e.cancel(ErrSleeping)
			return ErrSleeping
		}
		if rejected(err) {
			return fatal(err, "sleep "+name)
		}
		if try == 5 || !sleep(ctx, backoff) {
			return fmt.Errorf("could not start sleep %s: %w", name, err)
		}
		backoff *= 2
	}
}

// AwaitSignal waits for a signal named signal, sent to this task with Client.Signal, for at
// most timeout. It returns the signal, or nil if none came in time:
//
//	got, err := e.AwaitSignal(ctx, "approval", "approve", 24*time.Hour)
//	if err != nil {
//		return nil, err
//	}
//	if got == nil {
//		return escalate(ctx)
//	}
//
// A signal sent earlier is taken at once. Otherwise the orchestrator ends this attempt and
// frees the worker, like Sleep: AwaitSignal returns ErrSleeping, return that from the
// handler. The handler runs again from the start once a signal comes or the timeout passes,
// also across restarts. The outcome is recorded under the step name (shared with sub-blocks
// and sleeps), so when the handler runs again AwaitSignal returns it at once; each signal is
// delivered once. The timeout counts from the first call. A task with a plan has one set of
// signals, for all of its blocks.
func (e *Execution) AwaitSignal(ctx context.Context, name, signal string, timeout time.Duration) (*Signal, error) {
	for _, c := range e.Checkpoints {
		if c.Name == name {
			got, ok := signalOutcome(c.Output)
			if !ok {
				return nil, Fatal(fmt.Errorf("step %s was recorded by a sub-block or sleep, not by a wait for a signal", name))
			}
			return got, nil
		}
	}
	body := map[string]any{"lease_token": e.FencingToken, "name": name, "signal": signal, "timeout_ms": max(timeout.Milliseconds(), 1)}
	backoff := 100 * time.Millisecond
	for try := 1; ; try++ {
		var ack json.RawMessage
		err := e.post(ctx, "await-signal", body, &ack)
		if err == nil {
			var waiting struct {
				Waiting bool `json:"waiting"`
			}
			if json.Unmarshal(ack, &waiting) == nil && waiting.Waiting {
				e.cancel(ErrSleeping)
				return nil, ErrSleeping
			}
			got, ok := signalOutcome(ack)
			if !ok {
				return nil, fmt.Errorf("waiting for signal %s: unexpected answer", signal)
			}
			e.Checkpoints = append(e.Checkpoints, checkpoint{name, ack})
			return got, nil
		}
		// Also a lost answer to an earlier try that started the wait.
		if leaseLost(err) {
			e.cancel(ErrLeaseLost)
			return nil, ErrLeaseLost
		}
		if rejected(err) {
			return nil, fatal(err, "waiting for signal "+signal)
		}
		if try == 5 || !sleep(ctx, backoff) {
			return nil, fmt.Errorf("could not wait for signal %s: %w", signal, err)
		}
		backoff *= 2
	}
}

// signalOutcome reads a checkpoint recorded by a wait for a signal: the signal, or nil for
// a timeout. ok is false for a sub-block's output or a sleep's.
func signalOutcome(raw json.RawMessage) (got *Signal, ok bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || len(fields) != 1 {
		return nil, false
	}
	if s, has := fields["signal"]; has {
		if json.Unmarshal(s, &got) != nil || got == nil {
			return nil, false
		}
		return got, true
	}
	return nil, string(fields["timed_out"]) == "true"
}

func (e *Execution) post(ctx context.Context, action string, body, out any) error {
	return e.client.call(ctx, http.MethodPost, "/v1/tasks/"+e.ID+"/"+action, e.Traceparent, body, out)
}

// Worker takes tasks of one queue and runs them in goroutines. It asks only for as many
// as it has free slots, and keeps their leases while they run.
type Worker struct {
	// Concurrency is how many executions run at once. Default 100.
	Concurrency int
	// ID shows in the server's logs. Default host name and process id.
	ID string
	// PollWait is how long one request waits for work. Default 20 s, at most 30 s.
	PollWait time.Duration
	// DrainTimeout is how long Run waits for running work at the end. Default 30 s.
	DrainTimeout time.Duration
	// Log is slog.Default() if nil.
	Log *slog.Logger
	// HTTPClient is what Execution.Do sends with, for example with TLS settings of your own.
	// A plain client if nil; never the client that talks to the orchestrator.
	HTTPClient *http.Client

	client   *Client
	queue    string
	handlers map[string]Handler
}

// NewWorker makes a worker; change its fields and add handlers before Run.
func NewWorker(client *Client, queue string) *Worker {
	host, _ := os.Hostname()
	return &Worker{
		Concurrency:  100,
		ID:           fmt.Sprintf("%s-%d", host, os.Getpid()),
		PollWait:     20 * time.Second,
		DrainTimeout: 30 * time.Second,
		client:       client,
		queue:        queue,
		handlers:     map[string]Handler{},
	}
}

// On registers the handler of a block. Tasks without a plan go to the handler with the
// queue's name.
func (w *Worker) On(name string, h Handler) *Worker {
	w.handlers[name] = h
	return w
}

// Run works until ctx ends, then takes no more tasks and waits for the running ones.
// It returns an error if they did not finish within DrainTimeout; they are then retried
// once their leases end.
func (w *Worker) Run(ctx context.Context) error {
	log := w.Log
	if log == nil {
		log = slog.Default()
	}
	size := max(1, w.Concurrency)
	slots := make(chan struct{}, size)
	var running sync.WaitGroup
	backoff := 200 * time.Millisecond
	for ctx.Err() == nil {
		select {
		case slots <- struct{}{}: // one slot is free
			<-slots
		case <-ctx.Done():
			continue
		}
		var polled struct{ Tasks []*Execution }
		err := w.client.call(ctx, http.MethodPost, "/v1/workers/poll", "", map[string]any{
			"queue": w.queue, "worker_id": w.ID,
			// Only this loop takes slots, so at least this many stay free.
			"max_tasks": min(size-len(slots), 64),
			"wait_ms":   w.PollWait.Milliseconds(),
		}, &polled)
		if err != nil {
			if ctx.Err() == nil {
				log.Warn("poll failed; trying again", "in", backoff, "error", err)
				sleep(ctx, backoff)
				backoff = min(2*backoff, 10*time.Second)
			}
			continue
		}
		backoff = 200 * time.Millisecond
		received := time.Now()
		for _, e := range polled.Tasks {
			if e.DeadlineInMs != nil {
				e.deadline = received.Add(time.Duration(*e.DeadlineInMs) * time.Millisecond)
			}
			slots <- struct{}{}
			running.Add(1)
			go func(e *Execution) {
				defer func() { <-slots; running.Done() }()
				w.execute(context.WithoutCancel(ctx), log, e)
			}(e)
		}
	}
	done := make(chan struct{})
	go func() { running.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-time.After(w.DrainTimeout):
		return fmt.Errorf("%d executions did not finish within %s", len(slots), w.DrainTimeout)
	}
}

type outcome struct {
	Status    string          `json:"status"`
	Result    json.RawMessage `json:"result,omitempty"`
	Error     string          `json:"error,omitempty"`
	Retryable bool            `json:"retryable,omitempty"`
}

func (w *Worker) execute(base context.Context, log *slog.Logger, e *Execution) {
	name := e.Block
	if name == "" {
		name = e.Queue
	}
	log = log.With("activity", name, "attempt", e.Attempt, "task_id", e.TaskID())
	ctx, cancel := context.WithCancelCause(base)
	defer cancel(nil)
	e.client, e.cancel, e.calls = w.client, cancel, w.HTTPClient
	if !e.deadline.IsZero() {
		var stop context.CancelFunc
		ctx, stop = context.WithDeadlineCause(ctx, e.deadline, ErrTimedOut)
		defer stop()
	}

	beats, stop := context.WithCancel(base)
	defer stop()
	go e.heartbeats(beats, log)

	result, err := call(ctx, w.handlers[name], name, e)
	if errors.Is(err, ErrSleeping) || errors.Is(context.Cause(ctx), ErrSleeping) {
		log.Info("sleeps; the worker is free")
		return
	}
	if errors.Is(err, ErrLeaseLost) || errors.Is(context.Cause(ctx), ErrLeaseLost) {
		log.Warn("lease lost; giving up this attempt")
		e.stopped(base, log)
		return
	}
	if err != nil && errors.Is(context.Cause(ctx), ErrTimedOut) {
		log.Warn("the attempt timed out; the orchestrator records it", "error", err)
		e.stopped(base, log)
		return
	}
	o := outcome{Status: "success"}
	if err == nil {
		if o.Result, err = json.Marshal(result); err != nil {
			err = Fatal(fmt.Errorf("the result is not JSON: %w", err))
		}
	}
	if err != nil {
		var f *fatalError
		o = outcome{Status: "failure", Retryable: !errors.As(err, &f)}
		// The orchestrator cannot store NUL characters.
		o.Error = strings.ReplaceAll(err.Error(), "\x00", "\uFFFD")
		log.Warn("attempt failed", "error", err, "retryable", o.Retryable)
	}
	e.report(base, log, o)
}

// call runs the handler; a panic becomes an error, so it cannot end the whole worker.
func call(ctx context.Context, h Handler, name string, e *Execution) (result any, err error) {
	defer func() {
		if p := recover(); p != nil {
			slog.Error("handler panicked", "activity", name, "panic", p, "stack", string(debug.Stack()))
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	if h == nil {
		return nil, fmt.Errorf("this worker has no handler for %q", name)
	}
	return h(ctx, e)
}

// heartbeats keeps the lease. The lease is only known to be held up to LeaseMs after the
// last heartbeat that was answered: past that, another worker may have the execution, so
// the handler is stopped with ErrLeaseLost, also when the orchestrator cannot be reached.
func (e *Execution) heartbeats(ctx context.Context, log *slog.Logger) {
	// Measured here from when a heartbeat was sent, the orchestrator's lease started a
	// little earlier: stopping with a tenth of it left keeps the two from overlapping.
	lease := min(time.Duration(e.LeaseMs), 86_400_000) * time.Millisecond * 9 / 10
	every := min(max(time.Duration(e.LeaseMs/3), 100), 3_600_000) * time.Millisecond
	heldUntil := time.Now().Add(lease)
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Until(heldUntil)):
			log.Warn("no heartbeat answered within the lease; stopping, as another worker may have the execution")
			e.cancel(ErrLeaseLost)
			return
		case <-time.After(every):
		}
		var ack struct {
			CancelRequested bool `json:"cancel_requested"`
		}
		sent := time.Now()
		beat, stop := context.WithDeadline(ctx, heldUntil)
		err := e.post(beat, "heartbeat", map[string]any{"lease_token": e.FencingToken}, &ack)
		stop()
		switch {
		case ctx.Err() != nil:
			return
		case leaseLost(err):
			e.cancel(ErrLeaseLost)
			return
		case err != nil:
			log.Warn("heartbeat failed", "error", err)
			continue
		}
		heldUntil = sent.Add(lease)
		if ack.CancelRequested {
			e.cancel(context.Canceled)
		}
	}
}

// stopped tells the orchestrator that the handler has stopped without an outcome, so that
// the next attempt need not wait for the lease to run out. Best effort: when the
// orchestrator cannot be reached, the attempt counts as stopped once its lease has run out.
func (e *Execution) stopped(ctx context.Context, log *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := e.post(ctx, "stopped", map[string]any{"lease_token": e.FencingToken}, nil); err != nil {
		log.Debug("could not say the attempt stopped; its lease runs out instead", "error", err)
	}
}

// report tries as long as the lease can still be held: finished work must not be lost to
// a short outage.
func (e *Execution) report(ctx context.Context, log *slog.Logger, o outcome) {
	giveUp := time.Now().Add(min(time.Duration(e.LeaseMs), 86_400_000) * time.Millisecond)
	backoff, refused := 100*time.Millisecond, false
	for {
		err := e.post(ctx, "complete", map[string]any{"lease_token": e.FencingToken, "outcome": o}, nil)
		switch {
		case err == nil:
			return
		case leaseLost(err):
			// It timed out meanwhile, say: the handler has stopped all the same.
			e.stopped(ctx, log)
			return
		case rejected(err):
			log.Warn("the orchestrator refused the outcome", "error", err)
			if refused {
				return
			}
			refused = true
			o = outcome{Status: "failure", Error: "outcome refused: " + err.Error(), Retryable: o.Retryable}
			continue
		case time.Now().Add(backoff).After(giveUp):
			log.Warn("could not report; the task is retried once its lease ends", "error", err)
			return
		}
		sleep(ctx, backoff)
		backoff = min(2*backoff, 2*time.Second)
	}
}
