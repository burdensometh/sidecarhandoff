package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"

	"sidecarhandoff/plan"
	"sidecarhandoff/probe"
	"sidecarhandoff/records"
	"sidecarhandoff/state"
	"sidecarhandoff/terminate"
)

type Coordinator struct {
	mu      sync.Mutex
	Run     *records.Run
	Machine *state.Machine
	Starter Starter
	Probes  *probe.Controller
	Handles map[string]Process
	Output  io.Writer
	Clock   probe.Clock
	// CacheLoader reads local cache records for preparation gates;
	// os.ReadFile is used when nil.
	CacheLoader CacheLoader
}

func NewCoordinator(run *records.Run, starter Starter, output io.Writer, clock probe.Clock) (*Coordinator, error) {
	if run == nil || run.State == nil || run.Ledger == nil {
		return nil, errors.New("incomplete run")
	}
	if starter == nil {
		starter = OSStarter{}
	}
	if output == nil {
		output = io.Discard
	}
	if clock == nil {
		clock = probe.RealClock{}
	}
	m := &state.Machine{Pod: run.State, Sink: run.Ledger.Append, Now: clock.Now}
	c := &Coordinator{Run: run, Machine: m, Starter: starter, Handles: map[string]Process{}, Output: output, Clock: clock}
	c.Probes = &probe.Controller{Scheduler: probe.Scheduler{Clock: clock}, Machine: m}
	return c, nil
}

func (c *Coordinator) sync() { c.Run.State = c.Machine.Pod; c.Probes.Machine = c.Machine }

func (c *Coordinator) StartEligible(ctx context.Context) ([]string, error) {
	started, hopeless, err := c.reconcile(ctx)
	if len(hopeless) > 0 {
		if cerr := c.convergeUnqualified(ctx, hopeless); cerr != nil && err == nil {
			err = cerr
		}
	}
	return started, err
}

func (c *Coordinator) reconcile(ctx context.Context) ([]string, []GateReport, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch c.Machine.Pod.Phase {
	case state.PodTerminating, state.PodSucceeded, state.PodFailed:
		// A converged pod stays converged: reopening or late arrivals
		// must not release anything further.
		return nil, nil, nil
	}
	if c.Machine.Pod.Phase == state.PodPending {
		if err := c.Machine.Phase(state.PodStarting, ""); err != nil {
			return nil, nil, err
		}
	}
	waves, err := plan.Waves(c.Run.Spec)
	if err != nil {
		return nil, nil, err
	}
	idx := c.Run.Spec.Index()
	now := c.Clock.Now()
	var started []string
	hopeless := map[string]GateReport{}
	for _, wave := range waves {
		for _, name := range wave.Containers {
			cs := c.Machine.Pod.Containers[name]
			if cs.Phase != state.ContainerWaiting && cs.Phase != state.ContainerLost {
				continue
			}
			container := idx[name]
			if container.Preparation != nil {
				report := EvaluatePreparation(c.Machine.Pod, container, c.CacheLoader, now)
				if !report.Open {
					if report.Hopeless {
						hopeless[name] = report
					}
					continue
				}
			}
			if !c.dependenciesSatisfied(container) {
				continue
			}
			id := state.Identity{PodUID: c.Machine.Pod.UID, PodGeneration: c.Machine.Pod.Generation, Container: name, Attempt: cs.Attempt + 1}
			proc, err := c.Starter.Start(ctx, id, container, c.Output)
			if err != nil {
				return started, nil, fmt.Errorf("start %s: %w", name, err)
			}
			actual, err := c.Machine.Start(name, proc.PID())
			if err != nil {
				_ = proc.Kill()
				return started, nil, err
			}
			if actual != id {
				_ = proc.Kill()
				return started, nil, fmt.Errorf("identity allocation changed for %s", name)
			}
			c.Handles[name] = proc
			started = append(started, name)
			c.watch(ctx, proc, container)
			if container.StartupProbe != nil {
				if err = c.Probes.Start(ctx, id, "startup", *container.StartupProbe, nil); err != nil {
					return started, nil, err
				}
			} else if err = c.Machine.Ready(id); err != nil {
				return started, nil, err
			}
		}
	}
	// Consumers that already started keep running while one scheme stays
	// valid; once both lapse, the pod converges within its budget.
	for _, name := range c.Machine.Pod.Names() {
		container := idx[name]
		if container.Preparation == nil {
			continue
		}
		cs := c.Machine.Pod.Containers[name]
		if cs.Phase != state.ContainerRunning && cs.Phase != state.ContainerReady {
			continue
		}
		report := EvaluatePreparation(c.Machine.Pod, container, c.CacheLoader, now)
		if report.Hopeless {
			hopeless[name] = report
		}
	}
	c.sync()
	if c.allAppsReady() {
		_ = c.Machine.Phase(state.PodRunning, "")
		c.sync()
	}
	return started, sortedReports(hopeless), nil
}

func sortedReports(m map[string]GateReport) []GateReport {
	names := make([]string, 0, len(m))
	for n := range m {
		names = append(names, n)
	}
	sort.Strings(names)
	out := make([]GateReport, 0, len(m))
	for _, n := range names {
		out = append(out, m[n])
	}
	return out
}

// convergeUnqualified fails the pod once every preparation scheme for a
// consumer is exhausted. The failure lists every scheme's reason, and the
// pod converges within the existing termination budget.
func (c *Coordinator) convergeUnqualified(ctx context.Context, reports []GateReport) error {
	parts := make([]string, 0, len(reports))
	for _, r := range reports {
		parts = append(parts, fmt.Sprintf("preparation for %s unqualified: %s", r.Container, strings.Join(r.Reasons(), "; ")))
	}
	_, err := c.converge(ctx, "preparation-unqualified", strings.Join(parts, "; "))
	return err
}

// PreparationStatus evaluates every declared preparation against current
// pod state, the local cache, and the coordinator clock.
func (c *Coordinator) PreparationStatus() []GateReport {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx := c.Run.Spec.Index()
	now := c.Clock.Now()
	var out []GateReport
	for _, name := range c.Machine.Pod.Names() {
		container := idx[name]
		if container.Preparation == nil {
			continue
		}
		out = append(out, EvaluatePreparation(c.Machine.Pod, container, c.CacheLoader, now))
	}
	return out
}

func (c *Coordinator) dependenciesSatisfied(container plan.Container) bool {
	for _, dep := range container.DependsOn {
		d := c.Machine.Pod.Containers[dep]
		if d == nil {
			return false
		}
		if d.Role == plan.RoleInit {
			if d.Phase != state.ContainerTerminated || d.LastExit == nil || d.LastExit.ExitCode != 0 {
				return false
			}
		} else if d.Phase != state.ContainerReady {
			return false
		}
	}
	return true
}

func (c *Coordinator) allAppsReady() bool {
	found := false
	for _, s := range c.Machine.Pod.Containers {
		if s.Role == plan.RoleApp {
			found = true
			if s.Phase != state.ContainerReady {
				return false
			}
		}
	}
	return found
}

func (c *Coordinator) watch(ctx context.Context, p Process, spec plan.Container) {
	go func() {
		receipt, ok := <-p.Done()
		if !ok {
			return
		}
		c.mu.Lock()
		current, err := c.Machine.Pod.CurrentIdentity(receipt.Identity.Container)
		if err != nil || current != receipt.Identity {
			c.mu.Unlock()
			return
		}
		receipt.Expected = c.Machine.Pod.Containers[spec.Name].Phase == state.ContainerStopping
		if err = c.Machine.Exit(receipt); err != nil {
			c.mu.Unlock()
			return
		}
		delete(c.Handles, spec.Name)
		c.sync()
		initExited := spec.Role == plan.RoleInit
		appsDone := spec.Role == plan.RoleApp && c.Machine.Pod.AllAppsTerminated()
		c.mu.Unlock()
		if initExited {
			// A failed init can exhaust a preparation gate just as a
			// successful one can open it, so reconcile on any init exit.
			_, _ = c.StartEligible(ctx)
		}
		if appsDone {
			_, _ = c.Shutdown(context.Background(), "app-exited")
		}
	}()
}

func (c *Coordinator) Shutdown(ctx context.Context, reason string) ([]terminate.Result, error) {
	return c.converge(ctx, reason, "")
}

// converge shuts the pod down against its termination budget. A non-empty
// failure marks the pod failed with that message; otherwise the pod
// succeeds unless the shutdown itself errors. The first caller owns the
// convergence: once the pod is terminating or finished, later calls bow
// out instead of recomputing (and possibly downgrading) the outcome.
func (c *Coordinator) converge(ctx context.Context, reason, failure string) ([]terminate.Result, error) {
	c.mu.Lock()
	switch c.Machine.Pod.Phase {
	case state.PodTerminating, state.PodSucceeded, state.PodFailed:
		c.mu.Unlock()
		return nil, nil
	}
	if err := c.Machine.Deadline(c.Clock.Now().Add(c.Run.Spec.TerminationBudget)); err != nil {
		c.mu.Unlock()
		return nil, err
	}
	p, err := terminate.Build(c.Run.Spec, c.Machine.Pod, c.Clock.Now())
	if err != nil {
		c.mu.Unlock()
		return nil, err
	}
	handles := make(map[string]terminate.Handle, len(c.Handles))
	index := c.Run.Spec.Index()
	for n, h := range c.Handles {
		handles[n] = h
		if id, er := c.Machine.Pod.CurrentIdentity(n); er == nil {
			_ = c.Machine.Stop(id, reason, index[n].StopSignal)
		}
	}
	c.sync()
	c.mu.Unlock()
	runner := terminate.Runner{}
	results, runErr := runner.Execute(ctx, p, handles, "TERM")
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, result := range results {
		if result.Error == "" {
			current, e := c.Machine.Pod.CurrentIdentity(result.Container)
			if e == nil && current == result.Receipt.Identity && c.Machine.Pod.Containers[result.Container].Phase != state.ContainerTerminated {
				_ = c.Machine.Exit(result.Receipt)
			}
		}
	}
	phase := state.PodSucceeded
	msg := failure
	if msg != "" {
		phase = state.PodFailed
	}
	if runErr != nil {
		phase = state.PodFailed
		if msg == "" {
			msg = runErr.Error()
		} else {
			msg = msg + "; " + runErr.Error()
		}
	}
	e, _ := state.NewEvent(c.Clock.Now(), state.EventPodFinished, state.PhasePayload{Phase: phase, Failure: msg})
	if err := c.Machine.Commit(e); err != nil && runErr == nil {
		runErr = err
	}
	c.sync()
	_ = c.Run.SaveSnapshot()
	return results, runErr
}

func (c *Coordinator) Recover(ctx context.Context) ([]string, error) {
	c.mu.Lock()
	for _, cs := range c.Machine.Pod.Containers {
		if (cs.Phase == state.ContainerRunning || cs.Phase == state.ContainerReady || cs.Phase == state.ContainerStopping) && cs.PID != 0 {
			id := cs.Identity(c.Machine.Pod)
			e, _ := state.NewEvent(c.Clock.Now(), state.EventAttemptLost, map[string]any{"reason": "coordinator-reopened-without-handle"})
			e.Identity = &id
			if err := c.Machine.Commit(e); err != nil {
				c.mu.Unlock()
				return nil, err
			}
		}
	}
	c.sync()
	c.mu.Unlock()
	return c.StartEligible(ctx)
}

func (c *Coordinator) Status() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	b, _ := json.MarshalIndent(c.Machine.Pod, "", "  ")
	return b
}
func (c *Coordinator) ActiveNames() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.Handles))
	for n := range c.Handles {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}
