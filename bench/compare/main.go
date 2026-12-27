// Command compare runs the same workloads against Lightkeel, Temporal and Hatchet.
// See README.md.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// System is one orchestrator under test. Every unit of work is identified by an index; the
// workers call record(index) once per execution of a step.
type System interface {
	// StartWorkers starts in-process workers with this many concurrent executions.
	StartWorkers(ctx context.Context, slots int) error
	// Submit makes one single-step unit durably and returns once the system accepted it.
	Submit(ctx context.Context, i int) error
	// Run3 starts a workflow of three steps in sequence and waits for its result.
	Run3(ctx context.Context, i int) error
	// Outstanding counts single-step units not finished yet, as the server sees them.
	Outstanding(ctx context.Context) (int, error)
	// FanOut runs one parent that starts n children and waits for them all.
	FanOut(ctx context.Context, n int) error
	// Containers are the server's and its database's container names.
	Containers() (server, db string)
}

// Executions per index: the step handlers record here.
var (
	execMu sync.Mutex
	execs  = map[int]int{}
	ranAt  = map[int]time.Time{} // latest execution per index
	times  []time.Time           // every execution, in order
	total  atomic.Int64
	last   atomic.Int64 // unix ns of the latest execution
)

func record(i int) {
	execMu.Lock()
	execs[i]++
	now := time.Now()
	ranAt[i] = now
	times = append(times, now)
	execMu.Unlock()
	total.Add(1)
	last.Store(time.Now().UnixNano())
}

func resetExecs() {
	execMu.Lock()
	execs = map[int]int{}
	ranAt = map[int]time.Time{}
	times = nil
	execMu.Unlock()
	total.Store(0)
}

// Index ranges keep workloads apart, so the counts of one never mix with another's.
const (
	drainBase = 0
	wfBase    = 10_000_000
	fanBase   = 20_000_000
	crashBase = 30_000_000
)

type result map[string]any

func main() {
	system := flag.String("system", "lightkeel", "lightkeel, temporal or hatchet")
	only := flag.String("workloads", "submit,drain,workflow,fanout,crash", "comma-separated")
	n := flag.Int("n", 100_000, "units submitted, then drained")
	clients := flag.Int("clients", 64, "concurrent submitters")
	slots := flag.Int("slots", 1000, "concurrent executions of the workers")
	wfSerial := flag.Int("wf-serial", 200, "three-step workflows run one after another")
	wfCallers := flag.Int("wf-callers", 200, "concurrent callers for workflow throughput")
	wfTotal := flag.Int("wf-total", 10_000, "three-step workflows run by the concurrent callers")
	fan := flag.Int("fanout", 10_000, "children of the fan-out parent")
	crashN := flag.Int("crash-n", 20_000, "units of the crash test")
	out := flag.String("out", "", "file to write the results to (JSON)")
	flag.Parse()

	ctx := context.Background()
	var sys System
	var err error
	switch *system {
	case "lightkeel":
		sys, err = newLightkeel(ctx)
	case "temporal":
		sys, err = newTemporal(ctx)
	case "hatchet":
		sys, err = newHatchet(ctx)
	default:
		log.Fatalf("unknown system %q", *system)
	}
	if err != nil {
		log.Fatalf("%s: %v", *system, err)
	}
	server, db := sys.Containers()
	stats := newSampler(server, db)
	go stats.run()

	want := map[string]bool{}
	for _, w := range strings.Split(*only, ",") {
		want[strings.TrimSpace(w)] = true
	}
	results := result{"system": *system, "slots": *slots, "clients": *clients, "date": time.Now().UTC().Format(time.RFC3339)}
	phase := func(name string, f func() result) {
		if !want[name] {
			return
		}
		log.Printf("%s: %s ...", *system, name)
		stats.begin()
		r := f()
		r["resources"] = stats.end()
		results[name] = r
		b, _ := json.Marshal(r)
		log.Printf("%s: %s %s", *system, name, b)
	}

	phase("submit", func() result { return submitPhase(ctx, sys, drainBase, *n, *clients) })
	workersUp := false
	startWorkers := func() {
		if !workersUp {
			if err := sys.StartWorkers(ctx, *slots); err != nil {
				log.Fatalf("workers: %v", err)
			}
			workersUp = true
		}
	}
	phase("drain", func() result {
		resetExecs()
		start := time.Now()
		startWorkers()
		r := waitDrained(ctx, sys, *n, start, 30*time.Minute)
		return r
	})
	phase("workflow", func() result {
		startWorkers()
		return workflowPhase(ctx, sys, *wfSerial, *wfCallers, *wfTotal)
	})
	phase("fanout", func() result {
		startWorkers()
		resetExecs()
		start := time.Now()
		fctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		defer cancel()
		if err := sys.FanOut(fctx, *fan); err != nil {
			return result{"error": err.Error()}
		}
		took := time.Since(start)
		return result{"children": *fan, "seconds": took.Seconds(), "children_run": total.Load(), "twice": twice()}
	})
	phase("crash", func() result {
		startWorkers()
		return crashPhase(ctx, sys, *crashN, *clients)
	})

	b, _ := json.MarshalIndent(results, "", "  ")
	fmt.Println(string(b))
	if *out != "" {
		if err := os.WriteFile(*out, append(b, '\n'), 0o644); err != nil {
			log.Fatal(err)
		}
	}
	os.Exit(0)
}

// submitPhase submits n single-step units with `clients` concurrent submitters, no workers.
func submitPhase(ctx context.Context, sys System, base, n, clients int) result {
	lat := make([]time.Duration, n)
	var next atomic.Int64
	var errs atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				t := time.Now()
				if err := retry(ctx, func() error { return sys.Submit(ctx, base+i) }); err != nil {
					errs.Add(1)
				}
				lat[i] = time.Since(t)
			}
		}()
	}
	wg.Wait()
	took := time.Since(start)
	return result{
		"units": n, "seconds": took.Seconds(), "per_second": float64(n) / took.Seconds(),
		"latency_ms": percentiles(lat), "errors": errs.Load(),
	}
}

// waitDrained waits until n units ran and the server holds none unfinished.
func waitDrained(ctx context.Context, sys System, n int, start time.Time, limit time.Duration) result {
	report := time.Now()
	for time.Since(start) < limit {
		if time.Since(report) > 10*time.Second {
			left, err := sys.Outstanding(ctx)
			log.Printf("  %d of %d ran; server says %d unfinished (%v)", total.Load(), n, left, err)
			report = time.Now()
		}
		if total.Load() >= int64(n) {
			if left, err := sys.Outstanding(ctx); err == nil && left == 0 {
				took := time.Since(start)
				return result{"units": n, "seconds": took.Seconds(), "per_second": float64(n) / took.Seconds(),
					"executions": total.Load(), "twice": twice()}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return result{"error": "not drained in time", "executions": total.Load(), "twice": twice()}
}

func workflowPhase(ctx context.Context, sys System, serial, callers, totalRuns int) result {
	lat := make([]time.Duration, serial)
	ran := make([]time.Duration, serial)
	for i := 0; i < serial; i++ {
		t := time.Now()
		if err := sys.Run3(ctx, wfBase+i); err != nil {
			return result{"error": err.Error()}
		}
		lat[i] = time.Since(t)
		execMu.Lock()
		ran[i] = ranAt[wfBase+i].Sub(t)
		execMu.Unlock()
	}
	many := make([]time.Duration, totalRuns)
	var next atomic.Int64
	var errs atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for c := 0; c < callers; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= totalRuns {
					return
				}
				t := time.Now()
				if err := sys.Run3(ctx, wfBase+serial+i); err != nil {
					errs.Add(1)
				}
				many[i] = time.Since(t)
			}
		}()
	}
	wg.Wait()
	took := time.Since(start)
	return result{
		"one_caller_latency_ms": percentiles(lat),
		// Submit until the third step ran, whenever the caller learns of it.
		"one_caller_last_step_ran_ms": percentiles(ran),
		"callers":                     callers, "workflows": totalRuns, "seconds": took.Seconds(),
		"per_second": float64(totalRuns) / took.Seconds(), "latency_ms": percentiles(many), "errors": errs.Load(),
	}
}

// crashPhase: a backlog runs while the server is killed (SIGKILL) halfway and started again.
func crashPhase(ctx context.Context, sys System, n, clients int) result {
	resetExecs()
	// Submits go on while units run and while the server is down; they retry.
	start := time.Now()
	submitted := make(chan result, 1)
	go func() { submitted <- submitPhase(ctx, sys, crashBase, n, clients) }()
	for total.Load() < int64(n/2) {
		if time.Since(start) > 10*time.Minute {
			return result{"error": "backlog did not start"}
		}
		time.Sleep(5 * time.Millisecond)
	}
	server, _ := sys.Containers()
	killedAt := time.Now()
	before := total.Load()
	if out, err := exec.Command("docker", "kill", "-s", "KILL", server).CombinedOutput(); err != nil {
		return result{"error": fmt.Sprintf("kill: %v %s", err, out)}
	}
	if out, err := exec.Command("docker", "start", server).CombinedOutput(); err != nil {
		return result{"error": fmt.Sprintf("start: %v %s", err, out)}
	}
	sub := <-submitted
	r := waitDrained(ctx, sys, n, start, 15*time.Minute)
	missing := 0
	execMu.Lock()
	// The outage as workers saw it: the longest pause between two executions.
	var pause time.Duration
	for k := 1; k < len(times); k++ {
		pause = max(pause, times[k].Sub(times[k-1]))
	}
	for i := 0; i < n; i++ {
		if execs[crashBase+i] == 0 {
			missing++
		}
	}
	execMu.Unlock()
	r["submitted"] = sub["units"]
	r["submit_errors"] = sub["errors"]
	r["executions_before_kill"] = before
	r["longest_pause_s"] = pause.Seconds()
	r["killed_after_s"] = killedAt.Sub(start).Seconds()
	r["never_ran"] = missing
	return r
}

func twice() int {
	execMu.Lock()
	defer execMu.Unlock()
	n := 0
	for _, c := range execs {
		if c > 1 {
			n++
		}
	}
	return n
}

// retry retries a failed call for up to two minutes, as a client would across a restart.
func retry(ctx context.Context, f func() error) error {
	deadline := time.Now().Add(2 * time.Minute)
	for {
		err := f()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func percentiles(d []time.Duration) map[string]float64 {
	s := append([]time.Duration(nil), d...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	p := func(q float64) float64 {
		if len(s) == 0 {
			return 0
		}
		return float64(s[int(q*float64(len(s)-1))].Microseconds()) / 1000
	}
	return map[string]float64{"p50": p(0.5), "p95": p(0.95), "p99": p(0.99), "max": p(1)}
}

// sampler reads `docker stats` of the server and its database about every 3 seconds (each call
// takes about 2 s, then it sleeps 1 s). A phase shorter than that gets one sample.
type sampler struct {
	server, db string
	mu         sync.Mutex
	on         bool
	samples    map[string][]sample
}

type sample struct{ cpu, memMB float64 }

func newSampler(server, db string) *sampler {
	return &sampler{server: server, db: db, samples: map[string][]sample{}}
}

func (s *sampler) begin() {
	s.mu.Lock()
	s.on, s.samples = true, map[string][]sample{}
	s.mu.Unlock()
}

func (s *sampler) end() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.on = false
	out := map[string]any{}
	for name, xs := range s.samples {
		var peakCPU, peakMem, sum float64
		for _, x := range xs {
			peakCPU, peakMem, sum = max(peakCPU, x.cpu), max(peakMem, x.memMB), sum+x.cpu
		}
		role := "server"
		if name == s.db {
			role = "db"
		}
		out[role] = map[string]float64{"cpu_peak": peakCPU, "cpu_mean": sum / float64(max(1, len(xs))), "mem_peak_mb": peakMem}
	}
	return out
}

func (s *sampler) run() {
	for {
		raw, err := exec.Command("docker", "stats", "--no-stream", "--format", "{{.Name}};{{.CPUPerc}};{{.MemUsage}}", s.server, s.db).Output()
		if err == nil {
			s.mu.Lock()
			if s.on {
				for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
					f := strings.Split(line, ";")
					if len(f) != 3 {
						continue
					}
					cpu, _ := strconv.ParseFloat(strings.TrimSuffix(f[1], "%"), 64)
					s.samples[f[0]] = append(s.samples[f[0]], sample{cpu / 100, memMB(strings.Split(f[2], "/")[0])})
				}
			}
			s.mu.Unlock()
		}
		time.Sleep(time.Second)
	}
}

func memMB(s string) float64 {
	s = strings.TrimSpace(s)
	units := []struct {
		suffix string
		mb     float64
	}{{"GiB", 1024}, {"MiB", 1}, {"KiB", 1.0 / 1024}, {"GB", 1000}, {"MB", 1}, {"kB", 0.001}, {"B", 1.0 / (1 << 20)}}
	for _, u := range units {
		if strings.HasSuffix(s, u.suffix) {
			v, _ := strconv.ParseFloat(strings.TrimSuffix(s, u.suffix), 64)
			return v * u.mb
		}
	}
	return 0
}
