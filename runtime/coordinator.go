package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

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
	// HandoffGrace bounds soft-then-hard retirement of replaced and removed
	// attempts during a generation handoff. Zero means use the run's
	// termination budget.
	HandoffGrace time.Duration
	// handoffInProgress gates scheduling while a revision is being applied so
	// no consumer starts under a superseded spec.
	handoffInProgress bool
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
	c.Probes = &probe.Controller{
		Scheduler: probe.Scheduler{Clock: clock},
		Machine:   m,
		Lock:      c.mu.Lock,
		Unlock:    c.mu.Unlock,
	}
	return c, nil
}

func (c *Coordinator) sync() { c.Run.State = c.Machine.Pod; c.Probes.Machine = c.Machine }

func (c *Coordinator) StartEligible(ctx context.Context) ([]string, error) {
	c.mu.Lock()
	if c.handoffInProgress {
		// A revision is being applied: do not schedule under a superseded spec.
		c.mu.Unlock()
		return nil, nil
	}
	c.mu.Unlock()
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
			id := cs.Identity(c.Machine.Pod)
			id.Attempt = cs.Attempt + 1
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
		receipt.Expected = c.Machine.Pod.Containers[spec.Name].Phase == state.ContainerStopping
		if err = c.Machine.Exit(receipt); err != nil {
			c.mu.Unlock()
			return
		}
		delete(c.Handles, spec.Name)
		c.sync()
		initDone := spec.Role == plan.RoleInit && receipt.ExitCode == 0
		appsDone := spec.Role == plan.RoleApp && c.Machine.Pod.AllAppsTerminated()
		handoff := c.handoffInProgress
		c.mu.Unlock()
		if initDone && !handoff {
			_, _ = c.StartEligible(ctx)
		}
		// A handoff retires apps deliberately; their replacement starts once
		// the revision commits, so an all-apps-exited snapshot must not tear
		// the pod down while a handoff is in flight.
		if appsDone && !handoff {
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

// ResumePendingHandoff continues a durable handoff plan left by a previous
// process. Unlike Recover it does not mark live attempts lost, since the
// current coordinator owns their handles.
func (c *Coordinator) ResumePendingHandoff(ctx context.Context) (bool, error) {
	planFile, err := c.Run.ReadHandoffPlan()
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if _, err = c.pursueHandoff(ctx, *planFile); err != nil {
		return false, err
	}
	return true, nil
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
	// A handoff interrupted between plan write and commit resumes here and
	// converges on the exact same keep/replace/add/remove partition.
	if planFile, err := c.Run.ReadHandoffPlan(); err == nil {
		if _, err = c.pursueHandoff(ctx, *planFile); err != nil {
			return nil, err
		}
	}
	return c.StartEligible(ctx)
}

func sameDigest(a, b plan.Spec) (bool, error) {
	da, err := a.Digest()
	if err != nil {
		return false, err
	}
	db, err := b.Digest()
	if err != nil {
		return false, err
	}
	return da == db, nil
}

// Handoff applies a higher-generation spec to a running pod. Attempts whose
// command, role and dependencies are all unchanged keep their live process
// (and its original-generation identity); every other participant is retired
// and replaced. The durable plan written up front makes any failure step
// resumable with the same handoff set.
func (c *Coordinator) Handoff(ctx context.Context, next plan.Spec) (*plan.Revision, error) {
	revision, planFile, err := c.prepareHandoff(next)
	if err != nil {
		return nil, err
	}
	if revision == nil {
		// Requested revision already applied.
		return nil, nil
	}
	return c.pursueHandoff(ctx, planFile)
}

// ApplyHandoffRequest consumes a deposited higher-generation spec: the
// request file is removed on success or moved aside if the coordinator rejects
// it, so a bad request cannot wedge the run loop.
func (c *Coordinator) ApplyHandoffRequest(ctx context.Context) (bool, *plan.Revision, error) {
	spec, err := records.TakeHandoffRequest(c.Run.Dir)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil, nil
	}
	if err != nil {
		return false, nil, err
	}
	if err = os.Remove(records.HandoffRequestPath(c.Run.Dir)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, nil, err
	}
	revision, err := c.Handoff(ctx, *spec)
	if err != nil {
		badPath := filepath.Join(c.Run.Dir, fmt.Sprintf("handoff-request-rejected-gen%d.json", spec.Generation))
		if data, mErr := json.MarshalIndent(spec, "", "  "); mErr == nil {
			_ = os.WriteFile(badPath, data, 0o644)
		}
		return true, nil, err
	}
	return true, revision, nil
}

func (c *Coordinator) prepareHandoff(next plan.Spec) (*plan.Revision, records.HandoffPlan, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	current := c.Run.Spec
	if next.UID != current.UID {
		return nil, records.HandoffPlan{}, errors.New("pod UID cannot change in a revision")
	}
	// A durable plan always wins: pursueHandoff resumes idempotently whether or
	// not the generation event was already committed before the earlier failure.
	if pending, err := c.Run.ReadHandoffPlan(); err == nil {
		if pending.Spec.Generation != next.Generation {
			return nil, records.HandoffPlan{}, fmt.Errorf("handoff to generation %d already pending", pending.Spec.Generation)
		}
		pendingDigest, _ := pending.Spec.Digest()
		requestedDigest, _ := next.Digest()
		if pendingDigest != requestedDigest {
			return nil, records.HandoffPlan{}, fmt.Errorf("pending handoff to generation %d has a different spec", next.Generation)
		}
		// Same target: resume the recorded decision.
		rev := pending.Revision
		return &rev, *pending, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, records.HandoffPlan{}, err
	}
	if next.Generation == current.Generation {
		same, err := sameDigest(current, next)
		if err != nil {
			return nil, records.HandoffPlan{}, err
		}
		if same {
			// The requested revision is already fully applied and no plan remains.
			return nil, records.HandoffPlan{}, nil
		}
		return nil, records.HandoffPlan{}, fmt.Errorf("spec generation %d is current with a different spec", next.Generation)
	}
	if next.Generation < current.Generation {
		return nil, records.HandoffPlan{}, fmt.Errorf("cannot hand off to older generation %d (current %d)", next.Generation, current.Generation)
	}
	switch c.Machine.Pod.Phase {
	case state.PodTerminating, state.PodSucceeded, state.PodFailed:
		return nil, records.HandoffPlan{}, fmt.Errorf("cannot hand off pod in phase %s", c.Machine.Pod.Phase)
	}
	revision, err := plan.Diff(current, next)
	if err != nil {
		return nil, records.HandoffPlan{}, err
	}
	planFile := records.HandoffPlan{WrittenAt: c.Clock.Now(), Spec: next, Revision: revision}
	if err = c.Run.SaveHandoffPlan(planFile); err != nil {
		return nil, records.HandoffPlan{}, err
	}
	return &revision, planFile, nil
}

// pursueHandoff retires the replaced and removed attempts, commits the
// generation-handoff event, adopts the new spec, then schedules replacements.
// It is safe to re-enter: every stage is keyed on durable state.
func (c *Coordinator) pursueHandoff(ctx context.Context, planFile records.HandoffPlan) (*plan.Revision, error) {
	next := planFile.Spec
	revision := planFile.Revision
	keep, replace, added, removed := revisionPartitions(revision)

	c.mu.Lock()
	// Re-entrant entry: a previous process may already have committed the
	// generation event before failing during scheduling. The plan then makes
	// this retry resume at scheduling with the same partition.
	alreadyCommitted := c.Machine.Pod.Generation >= revision.ToGeneration
	committed := alreadyCommitted
	if !alreadyCommitted {
		c.handoffInProgress = true
		// A failure before the commit must release the scheduling gate so the
		// run loop stays alive for a retry.
		defer func() {
			c.mu.Lock()
			if !committed {
				c.handoffInProgress = false
			}
			c.mu.Unlock()
		}()
	}
	pod := c.Machine.Pod
	var retire []string
	if !alreadyCommitted {
		for _, name := range append(append([]string{}, replace...), removed...) {
			cs, ok := pod.Containers[name]
			if !ok {
				continue
			}
			if cs.Phase == state.ContainerRunning || cs.Phase == state.ContainerReady || cs.Phase == state.ContainerStopping {
				retire = append(retire, name)
			}
		}
		sort.Strings(retire)
	}
	handles := make(map[string]Process, len(retire))
	for _, name := range retire {
		handles[name] = c.Handles[name]
	}
	c.mu.Unlock()

	if !alreadyCommitted {
		// Retire under the still-current identities, so stop and exit facts
		// remain attributed to the old generation. The handoff cannot commit
		// until every retired attempt has exited.
		for _, name := range retire {
			if err := c.retireOne(ctx, name, handles[name]); err != nil {
				return nil, err
			}
		}

		c.mu.Lock()
		// Nothing retired may still be live before the commit.
		for _, name := range retire {
			cs, ok := c.Machine.Pod.Containers[name]
			if ok && (cs.Phase == state.ContainerRunning || cs.Phase == state.ContainerReady || cs.Phase == state.ContainerStopping) {
				c.mu.Unlock()
				return nil, fmt.Errorf("handoff blocked: %s did not exit", name)
			}
		}
		digest, err := next.Digest()
		if err != nil {
			c.mu.Unlock()
			return nil, err
		}
		roles := map[string]string{}
		for _, ctr := range next.Containers {
			if _, isAdded := stringLookup(added, ctr.Name); isAdded {
				roles[ctr.Name] = string(ctr.Role)
			}
			if _, isReplace := stringLookup(replace, ctr.Name); isReplace {
				if ch, ok := revision.ChangeFor(ctr.Name); ok {
					for _, k := range ch.Kinds {
						if k == plan.ChangeRole {
							roles[ctr.Name] = string(ctr.Role)
						}
					}
				}
			}
		}
		payload := state.HandoffPayload{
			FromGeneration: revision.FromGeneration,
			ToGeneration:   revision.ToGeneration,
			SpecDigest:     digest,
			Keep:           append([]string(nil), keep...),
			Replace:        append([]string(nil), replace...),
			Added:          append([]string(nil), added...),
			Removed:        append([]string(nil), removed...),
			Roles:          roles,
		}
		if err = c.Machine.Handoff(payload); err != nil {
			c.mu.Unlock()
			return nil, err
		}
		committed = true
		c.sync()
		if err = c.Run.AdoptSpec(next); err != nil {
			c.mu.Unlock()
			return nil, err
		}
		c.handoffInProgress = false
		c.sync()
		_ = c.Run.SaveSnapshot()
		c.mu.Unlock()
	}

	// Post-commit work is idempotent and is re-run on every resume until the
	// whole handoff, including replacement scheduling, has succeeded.
	if err := c.refreshKeptProbes(ctx, revision, next, keep); err != nil {
		return nil, err
	}
	started, err := c.StartEligible(ctx)
	if err != nil {
		return nil, err
	}
	_ = started
	// Only now is the durable plan consumed: a failure above leaves it on disk
	// so reopening converges on this same handoff set.
	if err = c.Run.ClearHandoffPlan(); err != nil {
		return nil, err
	}
	rev := revision
	return &rev, nil
}

// refreshKeptProbes restarts probes for retained processes whose probe policy
// changed, under their retained (old-generation) identity. Stopping first keeps
// the operation idempotent across handoff retries.
func (c *Coordinator) refreshKeptProbes(ctx context.Context, revision plan.Revision, next plan.Spec, keep []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, name := range keep {
		ch, changed := revision.ChangeFor(name)
		if !changed || !containsKind(ch.Kinds, plan.ChangeProbe) {
			continue
		}
		cs := c.Machine.Pod.Containers[name]
		if cs == nil || cs.Attempt == 0 {
			continue
		}
		id := cs.Identity(c.Machine.Pod)
		c.Probes.Stop(id, "startup")
		c.Probes.Stop(id, "readiness")
		ctr := next.Index()[name]
		if ctr.StartupProbe != nil && cs.Phase != state.ContainerReady {
			if err := c.Probes.Start(ctx, id, "startup", *ctr.StartupProbe, nil); err != nil {
				return err
			}
		}
	}
	return nil
}

// retireOne signals one live attempt and waits for its exit receipt under the
// old identity. A missing handle means the attempt already exited/lost.
func (c *Coordinator) retireOne(ctx context.Context, name string, proc Process) error {
	if proc == nil {
		return nil
	}
	grace := c.HandoffGrace
	if grace <= 0 {
		grace = c.Run.Spec.TerminationBudget
	}
	c.mu.Lock()
	cs, ok := c.Machine.Pod.Containers[name]
	if !ok || (cs.Phase != state.ContainerRunning && cs.Phase != state.ContainerReady && cs.Phase != state.ContainerStopping) {
		// The watch goroutine already retired this attempt.
		c.mu.Unlock()
		return nil
	}
	id := cs.Identity(c.Machine.Pod)
	if cs.Phase != state.ContainerStopping {
		_ = c.Machine.Stop(id, "generation-handoff", c.Run.Spec.Index()[name].StopSignal)
	}
	c.Probes.Stop(id, "startup")
	c.Probes.Stop(id, "readiness")
	c.mu.Unlock()
	soft := grace * 8 / 10
	if soft <= 0 {
		soft = grace
	}
	_ = proc.Signal("TERM")
	select {
	case <-proc.Done():
	case <-time.After(soft):
		if err := proc.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			return fmt.Errorf("kill %s: %w", name, err)
		}
		select {
		case <-proc.Done():
		case <-time.After(grace - soft):
			return fmt.Errorf("handoff retire %s: no exit receipt before grace", name)
		case <-ctx.Done():
			return ctx.Err()
		}
	case <-ctx.Done():
		return ctx.Err()
	}
	// The watch goroutine commits the exit event under the old identity. Give
	// it a bounded chance to land before pursueHandoff re-checks liveness.
	deadline := c.Clock.Now().Add(grace)
	for {
		c.mu.Lock()
		cs, ok := c.Machine.Pod.Containers[name]
		live := ok && (cs.Phase == state.ContainerRunning || cs.Phase == state.ContainerReady || cs.Phase == state.ContainerStopping)
		c.mu.Unlock()
		if !live {
			return nil
		}
		if !c.Clock.Now().Before(deadline) {
			return fmt.Errorf("handoff retire %s: exit receipt not committed", name)
		}
		select {
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func revisionPartitions(r plan.Revision) (keep, replace, added, removed []string) {
	for _, ch := range r.Changes {
		switch {
		case containsKind(ch.Kinds, plan.ChangeAdded):
			added = append(added, ch.Container)
		case containsKind(ch.Kinds, plan.ChangeRemoved):
			removed = append(removed, ch.Container)
		default:
			if ch.Disruptive {
				replace = append(replace, ch.Container)
			} else {
				keep = append(keep, ch.Container)
			}
		}
	}
	// Unchanged containers are kept too.
	keep = append(keep, r.KeepAttempts...)
	sort.Strings(keep)
	sort.Strings(replace)
	sort.Strings(added)
	sort.Strings(removed)
	return keep, replace, added, removed
}

func containsKind(kinds []plan.ChangeKind, want plan.ChangeKind) bool {
	for _, k := range kinds {
		if k == want {
			return true
		}
	}
	return false
}

func stringLookup(names []string, want string) (struct{}, bool) {
	for _, n := range names {
		if n == want {
			return struct{}{}, true
		}
	}
	return struct{}{}, false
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

// PhaseOf reports the current phase of a container under the coordinator
// lock; callers must not read PodState directly from other goroutines.
func (c *Coordinator) PhaseOf(name string) (state.ContainerPhase, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cs, ok := c.Machine.Pod.Containers[name]
	if !ok {
		return "", false
	}
	return cs.Phase, true
}

// Generation reports the current pod generation under the coordinator lock.
func (c *Coordinator) Generation() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Machine.Pod.Generation
}

// IdentityOf reports a container's current explicit identity.
func (c *Coordinator) IdentityOf(name string) (state.Identity, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Machine.Pod.CurrentIdentity(name)
}
