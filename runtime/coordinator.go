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
	// Probe goroutines commit through the same mutex as coordinator methods,
	// so ledger sequences can never interleave and state reads stay safe.
	c.Probes.WithMachine = func(fn func(*state.Machine)) {
		c.mu.Lock()
		defer c.mu.Unlock()
		fn(c.Machine)
	}
	// Readmission arrives from a probe goroutine without the coordinator lock;
	// sweep for newly eligible consumers (StartEligible takes the lock itself).
	c.Probes.OnReadmit = func(state.Identity) {
		_, _ = c.StartEligible(context.Background())
	}
	return c, nil
}

// UnderLock runs fn while holding the coordinator mutex, giving tests and
// callers a race-free view of mutable pod state.
func (c *Coordinator) UnderLock(fn func(*state.PodState)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	fn(c.Machine.Pod)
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
		} else if !d.AdmissionOpen() {
			// Maintenance keeps the provider ready for its current consumers
			// but denies this newly starting dependant until readmission.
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

func (c *Coordinator) Shutdown(ctx context.Context, reason string) ([]terminate.Result, error) {
	c.mu.Lock()
	if c.Machine.Pod.Phase != state.PodTerminating {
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

// BeginMaintenance temporarily revokes a running sidecar's eligibility for
// newly started dependants. The process keeps running and serving consumers that
// started before maintenance; no stop signal is sent.
func (c *Coordinator) BeginMaintenance(name, reason string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	cs, ok := c.Machine.Pod.Containers[name]
	if !ok {
		return fmt.Errorf("unknown container %s", name)
	}
	if cs.Role != plan.RoleSidecar && cs.Role != plan.RoleNativeSidecar {
		return fmt.Errorf("container %s role %s cannot enter maintenance", name, cs.Role)
	}
	if cs.Attempt == 0 {
		return fmt.Errorf("container %s has no running attempt", name)
	}
	if cs.Maintenance != nil && cs.Maintenance.Active() {
		return fmt.Errorf("container %s is already in maintenance", name)
	}
	id := cs.Identity(c.Machine.Pod)
	if err := c.Machine.BeginMaintenance(id, reason); err != nil {
		return err
	}
	c.sync()
	return nil
}

// EndMaintenance closes the maintenance window. Admission is not restored yet:
// a fresh probe verdict (or immediate readmission for a probe-less sidecar)
// must reopen it, so verdicts observed during or before maintenance cannot
// restore eligibility early.
func (c *Coordinator) EndMaintenance(ctx context.Context, name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	cs, ok := c.Machine.Pod.Containers[name]
	if !ok {
		return fmt.Errorf("unknown container %s", name)
	}
	if cs.Maintenance == nil || !cs.Maintenance.Active() {
		return fmt.Errorf("container %s has no active maintenance", name)
	}
	id := cs.Identity(c.Machine.Pod)
	if err := c.Machine.EndMaintenance(id); err != nil {
		return err
	}
	c.sync()
	container := c.Run.Spec.Index()[name]
	// Require a fresh verdict after the window closed. Probes configured with
	// readiness semantics keep running; otherwise a startup probe re-verifies.
	switch {
	case container.ReadinessProbe != nil:
		if !c.Probes.IsActive(id, "readiness") {
			if err := c.Probes.Start(ctx, id, "readiness", *container.ReadinessProbe, nil); err != nil {
				return err
			}
		}
	case container.StartupProbe != nil:
		if !c.Probes.IsActive(id, "startup") {
			if err := c.Probes.Start(ctx, id, "startup", *container.StartupProbe, nil); err != nil {
				return err
			}
		}
	default:
		// No probe policy means no stale verdict can exist; reopen directly.
		if err := c.Machine.Readmit(id); err != nil {
			return err
		}
		c.sync()
	}
	return nil
}
