package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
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

	// Shutdown is single-flight per coordinator: the app-exit watcher and an
	// external signal may both request termination, but only one plan and one
	// deadline write ever happen and callers share the outcome. A reopened
	// run builds a fresh Coordinator and therefore resumes against the
	// persisted absolute deadline.
	shutdownOnce    sync.Once
	shutdownDone    chan struct{}
	shutdownResults []terminate.Result
	shutdownErr     error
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
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.Machine.Pod.Phase == state.PodPending {
		if err := c.Machine.Phase(state.PodStarting, ""); err != nil {
			return nil, err
		}
	}
	waves, err := plan.Waves(c.Run.Spec)
	if err != nil {
		return nil, err
	}
	idx := c.Run.Spec.Index()
	var started []string
	for _, wave := range waves {
		for _, name := range wave.Containers {
			cs := c.Machine.Pod.Containers[name]
			if cs.Phase != state.ContainerWaiting && cs.Phase != state.ContainerLost {
				continue
			}
			container := idx[name]
			if !c.dependenciesSatisfied(container) {
				continue
			}
			id := state.Identity{PodUID: c.Machine.Pod.UID, PodGeneration: c.Machine.Pod.Generation, Container: name, Attempt: cs.Attempt + 1}
			proc, err := c.Starter.Start(ctx, id, container, c.Output)
			if err != nil {
				return started, fmt.Errorf("start %s: %w", name, err)
			}
			actual, err := c.Machine.Start(name, proc.PID())
			if err != nil {
				_ = proc.Kill()
				return started, err
			}
			if actual != id {
				_ = proc.Kill()
				return started, fmt.Errorf("identity allocation changed for %s", name)
			}
			c.Handles[name] = proc
			started = append(started, name)
			c.watch(ctx, proc, container)
			if container.StartupProbe != nil {
				if err = c.Probes.Start(ctx, id, "startup", *container.StartupProbe, nil); err != nil {
					return started, err
				}
			} else if err = c.Machine.Ready(id); err != nil {
				return started, err
			}
		}
	}
	c.sync()
	if c.allAppsReady() {
		_ = c.Machine.Phase(state.PodRunning, "")
		c.sync()
	}
	return started, nil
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
		cs := c.Machine.Pod.Containers[spec.Name]
		// The shutdown runner may already have recorded this exact receipt
		// (the process handle fans it out to both consumers). Never append a
		// duplicate exit event for the same attempt.
		if cs.Phase == state.ContainerTerminated && cs.LastExit != nil && cs.LastExit.Identity == receipt.Identity {
			delete(c.Handles, spec.Name)
			c.sync()
			c.mu.Unlock()
			return
		}
		receipt.Expected = cs.Phase == state.ContainerStopping
		if err = c.Machine.Exit(receipt); err != nil {
			c.mu.Unlock()
			return
		}
		delete(c.Handles, spec.Name)
		c.sync()
		initDone := spec.Role == plan.RoleInit && receipt.ExitCode == 0
		appsDone := spec.Role == plan.RoleApp && c.Machine.Pod.AllAppsTerminated()
		c.mu.Unlock()
		if initDone {
			_, _ = c.StartEligible(ctx)
		}
		if appsDone {
			_, _ = c.Shutdown(context.Background(), "app-exited")
		}
	}()
}

// Shutdown runs the ordered termination once for this coordinator. Concurrent
// callers (the all-apps-exited watcher and an external cancellation) receive
// the same result; the persisted deadline is never rewritten.
func (c *Coordinator) Shutdown(ctx context.Context, reason string) ([]terminate.Result, error) {
	c.shutdownOnce.Do(func() {
		c.shutdownDone = make(chan struct{})
		c.shutdownResults, c.shutdownErr = c.runShutdown(ctx, reason)
		close(c.shutdownDone)
	})
	<-c.shutdownDone
	return c.shutdownResults, c.shutdownErr
}

// Resume continues a reopened run. When the pod already entered termination
// (the immutable deadline event was replayed), it resumes shutdown against
// the persisted absolute deadline and therefore only spends the remaining
// budget. Otherwise it recovers lost handles and continues starting
// eligible containers.
func (c *Coordinator) Resume(ctx context.Context, reason string) ([]terminate.Result, error) {
	c.mu.Lock()
	terminating := c.Machine.Pod.Phase == state.PodTerminating || !c.Machine.Pod.TerminationDeadline.IsZero()
	c.mu.Unlock()
	if terminating {
		return c.Shutdown(ctx, reason)
	}
	if _, err := c.Recover(ctx); err != nil {
		return nil, err
	}
	return nil, nil
}

func (c *Coordinator) runShutdown(ctx context.Context, reason string) ([]terminate.Result, error) {
	c.mu.Lock()
	if c.Machine.Pod.Phase == state.PodSucceeded || c.Machine.Pod.Phase == state.PodFailed {
		// Already finalized by an earlier shutdown (or a reopened completed
		// run): nothing to signal and no new terminal event.
		c.mu.Unlock()
		return nil, nil
	}
	if c.Machine.Pod.Phase != state.PodTerminating {
		// First write of the single absolute deadline. The state machine makes
		// the deadline immutable; replay on reopen restores it.
		if err := c.Machine.Deadline(c.Clock.Now().Add(c.Run.Spec.TerminationBudget)); err != nil {
			c.mu.Unlock()
			return nil, err
		}
	}
	p, err := terminate.Build(c.Run.Spec, c.Machine.Pod, c.Clock.Now())
	if err != nil {
		c.mu.Unlock()
		return nil, err
	}
	handles := make(map[string]terminate.Handle, len(c.Handles))
	for n, h := range c.Handles {
		handles[n] = h
	}
	// Record the stop requests in the exact wave order the runner will use,
	// with the effective signal (per-container stop_signal or TERM). Writing
	// these before any signal preserves the state-machine invariant that
	// stop-requested precedes exit-observed for each attempt and gives the
	// ledger a deterministic handoff order.
	for _, wave := range p.Waves() {
		for _, s := range wave {
			id, er := c.Machine.Pod.CurrentIdentity(s.Container)
			if er != nil || id != s.Identity {
				continue
			}
			_ = c.Machine.Stop(id, reason, s.Signal)
		}
	}
	c.sync()
	c.mu.Unlock()
	runner := terminate.Runner{}
	results, runErr := runner.Execute(ctx, p, handles, "TERM")
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, result := range results {
		if result.Error == "" && result.Receipt.Identity.Valid() {
			current, e := c.Machine.Pod.CurrentIdentity(result.Container)
			if e == nil && current == result.Receipt.Identity && c.Machine.Pod.Containers[result.Container].Phase != state.ContainerTerminated {
				_ = c.Machine.Exit(result.Receipt)
			}
		}
	}
	phase := state.PodSucceeded
	failure := ""
	if runErr != nil {
		phase = state.PodFailed
		failure = runErr.Error()
	}
	e, _ := state.NewEvent(c.Clock.Now(), state.EventPodFinished, state.PhasePayload{Phase: phase, Failure: failure})
	if err := c.Machine.Commit(e); err != nil && runErr == nil {
		runErr = err
	}
	c.sync()
	_ = c.Run.SaveSnapshot()
	return results, runErr
}

func (c *Coordinator) Recover(ctx context.Context) ([]string, error) {
	c.mu.Lock()
	terminating := c.Machine.Pod.Phase == state.PodTerminating || !c.Machine.Pod.TerminationDeadline.IsZero()
	c.mu.Unlock()
	if terminating {
		// The run was reopened mid-termination: the absolute deadline was
		// already written and replayed. Resume the ordered shutdown against
		// that deadline instead of marking containers lost and restarting
		// them (which would hand the pod a fresh lifecycle).
		_, err := c.Shutdown(ctx, "reopen-recover")
		return nil, err
	}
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
