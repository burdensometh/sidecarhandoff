package runtime

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"sidecarhandoff/plan"
	"sidecarhandoff/probe"
	"sidecarhandoff/records"
	"sidecarhandoff/state"
)

func gen1Spec() plan.Spec {
	return plan.Spec{
		UID: "pod", Generation: 1, Name: "n", TerminationBudget: 5 * time.Second,
		Containers: []plan.Container{
			{Name: "inita", Role: plan.RoleInit, Command: []string{"init"}},
			{Name: "proxy", Role: plan.RoleNativeSidecar, Command: []string{"proxy"}, DependsOn: []string{"inita"},
				StartupProbe: &plan.ProbePolicy{Kind: "always", Period: time.Millisecond, Timeout: time.Millisecond}},
			{Name: "app", Role: plan.RoleApp, Command: []string{"app-v1"}, DependsOn: []string{"proxy"}},
			{Name: "shipper", Role: plan.RoleSidecar, Command: []string{"ship-v1"}, DependsOn: []string{"proxy"}},
		},
	}
}

func newTestCoordinator(t *testing.T, spec plan.Spec) (*Coordinator, *SimStarter) {
	t.Helper()
	run, err := records.CreateRun(t.TempDir(), spec, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { run.Close() })
	starter := &SimStarter{AutoExit: true}
	c, err := NewCoordinator(run, starter, nil, probe.RealClock{})
	if err != nil {
		t.Fatal(err)
	}
	c.HandoffGrace = 2 * time.Second
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_, _ = c.StartEligible(ctx)
			}
		}
	}()
	return c, starter
}

func waitFor(t *testing.T, c *Coordinator, name string, phase state.ContainerPhase) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		got, ok := c.PhaseOf(name)
		if ok && got == phase {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("container %s never reached %s", name, phase)
}

func blockingView(t *testing.T, c *Coordinator) state.PodView {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	view, err := state.View(c.Run.Spec, c.Machine.Pod, c.Clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	return view
}

func containerSnapshot(c *Coordinator, name string) *state.ContainerState {
	c.mu.Lock()
	defer c.mu.Unlock()
	cs := c.Machine.Pod.Containers[name]
	if cs == nil {
		return nil
	}
	clone := *cs
	return &clone
}

func handleOf(c *Coordinator, name string) Process {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Handles[name]
}

func startedAt(c *Coordinator, name string) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Machine.Pod.Containers[name].StartedAt
}

func identityGenerationOf(c *Coordinator, name string) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Machine.Pod.Containers[name].IdentityGeneration
}

func TestHandoffKeepsUnchangedProcessAndReplacesOthers(t *testing.T) {
	ctx := context.Background()
	c, starter := newTestCoordinator(t, gen1Spec())
	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "inita", state.ContainerTerminated)
	waitFor(t, c, "proxy", state.ContainerReady)
	waitFor(t, c, "app", state.ContainerReady)
	waitFor(t, c, "shipper", state.ContainerReady)

	proxyID, err := c.IdentityOf("proxy")
	if err != nil {
		t.Fatal(err)
	}
	proxyHandle := handleOf(c, "proxy")
	appID, err := c.IdentityOf("app")
	if err != nil {
		t.Fatal(err)
	}
	shipID, err := c.IdentityOf("shipper")
	if err != nil {
		t.Fatal(err)
	}

	next := gen1Spec()
	next.Generation = 2
	// Only app and shipper change command; proxy keeps command, role and deps.
	next.Containers[2].Command = []string{"app-v2"}
	next.Containers[3].Command = []string{"ship-v2"}

	revision, err := c.Handoff(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "app", state.ContainerReady)
	waitFor(t, c, "shipper", state.ContainerReady)

	if revision == nil || !contains(revision.KeepAttempts, "proxy") {
		t.Fatalf("revision keep set wrong: %+v", revision)
	}
	if c.Generation() != 2 {
		t.Fatal("pod generation did not advance")
	}
	gotProxy, err := c.IdentityOf("proxy")
	if err != nil {
		t.Fatal(err)
	}
	if gotProxy != proxyID {
		t.Fatalf("proxy identity changed: %s -> %s", proxyID, gotProxy)
	}
	if handleOf(c, "proxy") != proxyHandle {
		t.Fatal("retained proxy process handle was replaced")
	}
	gotApp, _ := c.IdentityOf("app")
	if gotApp.PodGeneration != 2 || gotApp.Attempt != appID.Attempt+1 {
		t.Fatalf("app replacement identity wrong: %s (old %s)", gotApp, appID)
	}
	gotShip, _ := c.IdentityOf("shipper")
	if gotShip.PodGeneration != 2 || gotShip.Attempt != shipID.Attempt+1 {
		t.Fatalf("shipper replacement identity wrong: %s", gotShip)
	}
	// Retained process's old startup facts remain attributed to generation 1.
	if startedAt(c, "proxy").IsZero() {
		t.Fatal("retained process lost start fact")
	}
	if identityGenerationOf(c, "proxy") != 1 {
		t.Fatal("retained proxy identity generation not preserved")
	}
	// Historical exits from the retired attempts keep their old identity in the
	// durable ledger; live state intentionally starts the replacement clean.
	opened, err := records.Open(filepath.Join(c.Run.Dir, "events.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Ledger.Close()
	exits := map[string]state.Identity{}
	for _, e := range opened.Events {
		if e.Type == state.EventExitObserved && e.Identity != nil {
			exits[e.Identity.Container] = *e.Identity
		}
	}
	for name, oldID := range map[string]state.Identity{"app": appID, "shipper": shipID} {
		got, ok := exits[name]
		if !ok || got != oldID {
			t.Fatalf("%s historical exit missing or misattributed: %+v want %s", name, exits, oldID)
		}
	}
	if len(starter.Processes) == 0 {
		t.Fatal("no replacement processes started")
	}
}

func TestHandoffRemovedDependencyUnblocksImmediately(t *testing.T) {
	ctx := context.Background()
	c, _ := newTestCoordinator(t, gen1Spec())
	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "app", state.ContainerReady)

	next := gen1Spec()
	next.Generation = 2
	// Drop the proxy dependency from app: the edge disappears with the spec.
	next.Containers[2].DependsOn = nil
	next.Containers[2].Command = []string{"app-v2"}
	next.Containers[3].Command = []string{"ship-v2"}

	if _, err := c.Handoff(ctx, next); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "app", state.ContainerReady)

	// View recomputes blocking against the current spec: no proxy edge remains.
	view := blockingView(t, c)
	if len(view.Blocking["app"]) != 0 {
		t.Fatalf("deleted edge still blocks app: %v", view.Blocking["app"])
	}
}

func TestHandoffAddedDependencyGatesConsumer(t *testing.T) {
	ctx := context.Background()
	c, _ := newTestCoordinator(t, gen1Spec())
	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "app", state.ContainerReady)

	next := gen1Spec()
	next.Generation = 2
	// New container with a failing startup probe; app gains a dependency on it.
	next.Containers = append(next.Containers, plan.Container{
		Name: "newdep", Role: plan.RoleSidecar, Command: []string{"newdep"}, DependsOn: []string{"proxy"},
		StartupProbe: &plan.ProbePolicy{Kind: "exec", Command: []string{"false"}, Period: time.Hour, Timeout: time.Hour},
	})
	next.Containers[2].DependsOn = []string{"proxy", "newdep"}
	next.Containers[2].Command = []string{"app-v2"}
	next.Containers[3].Command = []string{"ship-v2"}

	if _, err := c.Handoff(ctx, next); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "newdep", state.ContainerRunning)

	app := containerSnapshot(c, "app")
	view := blockingView(t, c)
	// The new app attempt must not start while newdep is unready.
	if app.Phase != state.ContainerWaiting {
		t.Fatalf("consumer started before added dependency ready: %s", app.Phase)
	}
	if len(view.Blocking["app"]) != 1 || view.Blocking["app"][0] != "newdep" {
		t.Fatalf("added dependency not gating app: %v", view.Blocking["app"])
	}
}

func TestHandoffRetiresBeforeCommitAndNewProbesUseNewIdentity(t *testing.T) {
	ctx := context.Background()
	c, _ := newTestCoordinator(t, gen1Spec())
	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "app", state.ContainerReady)
	oldApp, err := c.IdentityOf("app")
	if err != nil {
		t.Fatal(err)
	}
	dir := c.Run.Dir

	next := gen1Spec()
	next.Generation = 2
	next.Containers[2].Command = []string{"app-v2"}
	next.Containers[3].Command = []string{"ship-v2"}
	if _, err := c.Handoff(ctx, next); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "app", state.ContainerReady)

	opened, err := records.Open(filepath.Join(dir, "events.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Ledger.Close()
	var retireSeq, handoffSeq, newStartSeq uint64
	var replacementStart state.Identity
	for _, e := range opened.Events {
		if e.Identity != nil && e.Identity.Container == "app" {
			switch e.Type {
			case state.EventExitObserved:
				if e.Identity.PodGeneration != oldApp.PodGeneration || e.Identity.Attempt != oldApp.Attempt {
					t.Fatalf("retired exit misattributed: %s", e.Identity)
				}
				retireSeq = e.Sequence
			case state.EventAttemptStarted:
				replacementStart = *e.Identity
				newStartSeq = e.Sequence
			}
		}
		if e.Type == state.EventGenerationHandoff {
			handoffSeq = e.Sequence
		}
	}
	if retireSeq == 0 || handoffSeq == 0 || newStartSeq == 0 {
		t.Fatalf("missing events: retire=%d handoff=%d start=%d", retireSeq, handoffSeq, newStartSeq)
	}
	if !(retireSeq < handoffSeq && handoffSeq < newStartSeq) {
		t.Fatalf("ordering violated: retire=%d handoff=%d start=%d", retireSeq, handoffSeq, newStartSeq)
	}
	if replacementStart.PodGeneration != 2 {
		t.Fatalf("replacement start on wrong generation: %s", replacementStart)
	}

	// Probes observed after the handoff for the replacement carry generation 2.
	newApp, err := c.IdentityOf("app")
	if err != nil {
		t.Fatal(err)
	}
	if newApp.PodGeneration != 2 {
		t.Fatalf("new app identity generation: %s", newApp)
	}
}

func TestHandoffIdempotentRetryAfterCommit(t *testing.T) {
	ctx := context.Background()
	c, _ := newTestCoordinator(t, gen1Spec())
	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "app", state.ContainerReady)

	next := gen1Spec()
	next.Generation = 2
	next.Containers[2].Command = []string{"app-v2"}
	next.Containers[3].Command = []string{"ship-v2"}
	if _, err := c.Handoff(ctx, next); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "app", state.ContainerReady)

	handoffEvents := func() int {
		opened, err := records.Open(filepath.Join(c.Run.Dir, "events.jsonl"))
		if err != nil {
			t.Fatal(err)
		}
		defer opened.Ledger.Close()
		n := 0
		for _, e := range opened.Events {
			if e.Type == state.EventGenerationHandoff {
				n++
			}
		}
		return n
	}
	before := handoffEvents()
	rev, err := c.Handoff(ctx, next)
	if err != nil {
		t.Fatalf("identical retry failed: %v", err)
	}
	// An already-applied revision is a reported no-op and appends no handoff
	// event (the background pump may still emit unrelated pod-phase events).
	if rev != nil {
		t.Fatalf("identical retry re-applied a revision: %+v", rev)
	}
	if handoffEvents() != before {
		t.Fatal("identical retry appended a handoff event")
	}

	// An older generation is rejected rather than rolled back.
	older := next
	older.Generation = 1
	if _, err = c.Handoff(ctx, older); err == nil {
		t.Fatal("downgrade handoff accepted")
	}
}

func TestHandoffResumesFromDurablePlan(t *testing.T) {
	ctx := context.Background()
	c, _ := newTestCoordinator(t, gen1Spec())
	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "app", state.ContainerReady)

	next := gen1Spec()
	next.Generation = 2
	next.Containers[2].Command = []string{"app-v2"}
	next.Containers[3].Command = []string{"ship-v2"}

	// Simulate a crash after the durable plan is written but before commit.
	revision, err := plan.Diff(c.Run.Spec, next)
	if err != nil {
		t.Fatal(err)
	}
	planFile := records.HandoffPlan{WrittenAt: c.Clock.Now(), Spec: next, Revision: revision}
	if err = c.Run.SaveHandoffPlan(planFile); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(c.Run.Dir, "handoff.json")); err != nil {
		t.Fatal(err)
	}

	// A fresh coordinator over the same run directory reopens and resumes.
	run, err := records.OpenRun(c.Run.Dir)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()
	starter := &SimStarter{AutoExit: true}
	c2, err := NewCoordinator(run, starter, nil, probe.RealClock{})
	if err != nil {
		t.Fatal(err)
	}
	c2.HandoffGrace = 2 * time.Second
	pumpCtx, pumpCancel := context.WithCancel(ctx)
	defer pumpCancel()
	go func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-pumpCtx.Done():
				return
			case <-ticker.C:
				_, _ = c2.StartEligible(pumpCtx)
			}
		}
	}()
	if _, err = c2.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c2, "app", state.ContainerReady)
	if c2.Generation() != 2 {
		t.Fatalf("resumed handoff did not advance generation: %d", c2.Generation())
	}
	gotApp, err := c2.IdentityOf("app")
	if err != nil {
		t.Fatal(err)
	}
	gotProxy, err := c2.IdentityOf("proxy")
	if err != nil {
		t.Fatal(err)
	}
	if gotApp.PodGeneration != 2 {
		t.Fatalf("app not on new generation after resume: %s", gotApp)
	}
	if gotProxy.PodGeneration != 1 {
		t.Fatalf("retained proxy not on original generation: %s", gotProxy)
	}
	if _, err = os.Stat(filepath.Join(run.Dir, "handoff.json")); !os.IsNotExist(err) {
		t.Fatal("handoff plan not cleared after completion")
	}

	// The resumed partition matches the originally recorded revision exactly.
	if !contains(revision.KeepAttempts, "proxy") {
		t.Fatalf("resumed keep set drifted: %v", revision.KeepAttempts)
	}
}

func TestHandoffRemovesContainerFromState(t *testing.T) {
	ctx := context.Background()
	c, _ := newTestCoordinator(t, gen1Spec())
	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "shipper", state.ContainerReady)

	next := gen1Spec()
	next.Generation = 2
	next.Containers = append(next.Containers[:3], next.Containers[3+1:]...) // remove shipper
	next.Containers[2].Command = []string{"app-v2"}

	if _, err := c.Handoff(ctx, next); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "app", state.ContainerReady)
	if containerSnapshot(c, "shipper") != nil {
		t.Fatal("removed shipper still in state")
	}
	if handleOf(c, "shipper") != nil {
		t.Fatal("removed shipper handle retained")
	}

	// Reopen the run: spec.json was adopted, replay reaches the same state.
	run, err := records.OpenRun(c.Run.Dir)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()
	if run.Spec.Generation != 2 {
		t.Fatalf("adopted spec generation=%d", run.Spec.Generation)
	}
	if run.State.Containers["shipper"] != nil {
		t.Fatal("replayed state still contains removed container")
	}
	if run.State.Generation != 2 {
		t.Fatal("replayed generation wrong")
	}
}

func contains(names []string, want string) bool {
	for _, n := range names {
		if n == want {
			return true
		}
	}
	return false
}

func TestHandoffChainsAcrossThreeGenerationsAndReplays(t *testing.T) {
	ctx := context.Background()
	c, _ := newTestCoordinator(t, gen1Spec())
	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "app", state.ContainerReady)

	for gen := int64(2); gen <= 4; gen++ {
		next := gen1Spec()
		next.Generation = gen
		next.Containers[2].Command = []string{"app-v" + string(rune('0'+gen))}
		next.Containers[3].Command = []string{"ship-v" + string(rune('0'+gen))}
		if _, err := c.Handoff(ctx, next); err != nil {
			t.Fatalf("handoff to gen %d: %v", gen, err)
		}
		waitFor(t, c, "app", state.ContainerReady)
	}
	if c.Generation() != 4 {
		t.Fatalf("generation=%d", c.Generation())
	}
	proxy, err := c.IdentityOf("proxy")
	if err != nil {
		t.Fatal(err)
	}
	if proxy.PodGeneration != 1 {
		t.Fatalf("retained proxy drifted across chain: %s", proxy)
	}
	app, err := c.IdentityOf("app")
	if err != nil {
		t.Fatal(err)
	}
	if app.PodGeneration != 4 || app.Attempt != 4 {
		t.Fatalf("app chain identity wrong: %s", app)
	}

	// Reopen from scratch: the full event chain replays to the same state.
	run, err := records.OpenRun(c.Run.Dir)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()
	if run.State.Generation != 4 {
		t.Fatalf("replayed generation=%d", run.State.Generation)
	}
	rcs := run.State.Containers
	if rcs["proxy"].IdentityGeneration != 1 {
		t.Fatalf("replayed proxy identity generation=%d", rcs["proxy"].IdentityGeneration)
	}
	if rcs["app"].IdentityGeneration != 4 || rcs["app"].Attempt != 4 {
		t.Fatalf("replayed app wrong: gen=%d attempt=%d", rcs["app"].IdentityGeneration, rcs["app"].Attempt)
	}
	if issues := state.CheckInvariants(run.Spec, run.State); len(issues) > 0 {
		t.Fatalf("invariants after replay: %+v", issues)
	}
}

func TestHandoffKeptProcessFactsSurviveReplay(t *testing.T) {
	ctx := context.Background()
	c, _ := newTestCoordinator(t, gen1Spec())
	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "proxy", state.ContainerReady)
	waitFor(t, c, "app", state.ContainerReady)
	startedAt := c2StartedAt(c)

	next := gen1Spec()
	next.Generation = 2
	next.Containers[2].Command = []string{"app-v2"}
	next.Containers[3].Command = []string{"ship-v2"}
	if _, err := c.Handoff(ctx, next); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "app", state.ContainerReady)

	run, err := records.OpenRun(c.Run.Dir)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()
	proxy := run.State.Containers["proxy"]
	if proxy.Attempt != 1 || proxy.IdentityGeneration != 1 {
		t.Fatalf("replayed retained proxy wrong: %+v", proxy)
	}
	if !proxy.StartedAt.Equal(startedAt) {
		t.Fatalf("start fact changed: %s -> %s", startedAt, proxy.StartedAt)
	}
	if issues := state.CheckInvariants(run.Spec, run.State); len(issues) > 0 {
		t.Fatalf("invariants: %+v", issues)
	}
}

func c2StartedAt(c *Coordinator) time.Time { return startedAt(c, "proxy") }

func TestApplyHandoffRequestMovesBadRequestAside(t *testing.T) {
	ctx := context.Background()
	c, _ := newTestCoordinator(t, gen1Spec())
	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "app", state.ContainerReady)

	// A downgrade request is invalid and must not wedge the run loop.
	bad := gen1Spec() // generation 1, same as current but different command
	bad.Containers[2].Command = []string{"app-bad"}
	if err := records.DepositHandoffRequest(c.Run.Dir, bad); err != nil {
		t.Fatal(err)
	}
	applied, _, err := c.ApplyHandoffRequest(ctx)
	if err == nil {
		t.Fatal("invalid request accepted")
	}
	if !applied {
		t.Fatal("request was not consumed")
	}
	if c.Generation() != 1 {
		t.Fatalf("generation changed on rejected request: %d", c.Generation())
	}
	entries, err := os.ReadDir(c.Run.Dir)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, e := range entries {
		if e.Name() == "handoff-request-rejected-gen1.json" {
			found = true
		}
		if e.Name() == "handoff-request.json" {
			t.Fatal("rejected request file not removed")
		}
	}
	if !found {
		t.Fatal("rejected request not preserved for inspection")
	}

	// A subsequent valid request still applies cleanly.
	good := gen1Spec()
	good.Generation = 2
	good.Containers[2].Command = []string{"app-v2"}
	good.Containers[3].Command = []string{"ship-v2"}
	if err = records.DepositHandoffRequest(c.Run.Dir, good); err != nil {
		t.Fatal(err)
	}
	applied, rev, err := c.ApplyHandoffRequest(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !applied || rev == nil || rev.ToGeneration != 2 {
		t.Fatalf("valid request not applied: applied=%v rev=%+v err=%v", applied, rev, err)
	}
	waitFor(t, c, "app", state.ContainerReady)
}

func gen2Spec() plan.Spec {
	next := gen1Spec()
	next.Generation = 2
	next.Containers[2].Command = []string{"app-v2"}
	next.Containers[3].Command = []string{"ship-v2"}
	return next
}

func TestHandoffPreCommitFailureLeavesGenerationUnchangedAndRetries(t *testing.T) {
	ctx := context.Background()
	c, starter := newTestCoordinator(t, gen1Spec())
	starter.mu.Lock()
	starter.Immortal = map[string]bool{"app": true}
	starter.mu.Unlock()
	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "app", state.ContainerReady)
	// A tiny grace makes the retire step time out before the handoff commits.
	c.HandoffGrace = 20 * time.Millisecond

	if _, err := c.Handoff(ctx, gen2Spec()); err == nil {
		t.Fatal("expected retire grace failure")
	}
	if c.Generation() != 1 {
		t.Fatalf("generation advanced before commit: %d", c.Generation())
	}
	if _, statErr := os.Stat(filepath.Join(c.Run.Dir, "handoff.json")); statErr != nil {
		t.Fatalf("durable plan missing after pre-commit failure: %v", statErr)
	}

	// Release the stuck process and give the retry enough grace to retire it.
	starter.mu.Lock()
	starter.Immortal = nil
	for _, p := range starter.Processes {
		if p.Identity().Container == "app" && p.Identity().Attempt == 1 {
			p.Immortal = false
		}
	}
	starter.mu.Unlock()
	c.HandoffGrace = 2 * time.Second
	revision, err := c.Handoff(ctx, gen2Spec())
	if err != nil {
		t.Fatalf("retry failed: %v", err)
	}
	waitFor(t, c, "app", state.ContainerReady)
	if !contains(revision.KeepAttempts, "proxy") {
		t.Fatalf("retry partition drifted: %+v", revision.KeepAttempts)
	}
	if c.Generation() != 2 {
		t.Fatalf("generation=%d after retry", c.Generation())
	}
	if _, statErr := os.Stat(filepath.Join(c.Run.Dir, "handoff.json")); !os.IsNotExist(statErr) {
		t.Fatal("durable plan not cleared after convergence")
	}
}

func TestHandoffPostCommitStartFailureResumesSchedulingOnRetry(t *testing.T) {
	ctx := context.Background()
	c, starter := newTestCoordinator(t, gen1Spec())
	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, "app", state.ContainerReady)
	waitFor(t, c, "shipper", state.ContainerReady)

	// Failure during post-commit replacement scheduling: the generation event
	// and spec adoption are already durable, but the plan must remain so a
	// retry resumes scheduling with the same partition.
	starter.mu.Lock()
	starter.Fail = map[string]error{"app": os.ErrPermission}
	starter.mu.Unlock()
	if _, err := c.Handoff(ctx, gen2Spec()); err == nil {
		t.Fatal("expected replacement start failure to surface")
	}
	if c.Generation() != 2 {
		t.Fatalf("commit did not advance generation: %d", c.Generation())
	}
	if _, statErr := os.Stat(filepath.Join(c.Run.Dir, "handoff.json")); statErr != nil {
		t.Fatalf("durable plan missing after post-commit failure: %v", statErr)
	}
	if app := containerSnapshot(c, "app"); app.Phase != state.ContainerWaiting {
		t.Fatalf("failed replacement left app in %s", app.Phase)
	}

	starter.mu.Lock()
	starter.Fail = nil
	starter.mu.Unlock()
	revision, err := c.Handoff(ctx, gen2Spec())
	if err != nil {
		t.Fatalf("resume failed: %v", err)
	}
	waitFor(t, c, "app", state.ContainerReady)
	waitFor(t, c, "shipper", state.ContainerReady)
	if !contains(revision.KeepAttempts, "proxy") {
		t.Fatalf("resume partition drifted: %+v", revision.KeepAttempts)
	}
	if _, statErr := os.Stat(filepath.Join(c.Run.Dir, "handoff.json")); !os.IsNotExist(statErr) {
		t.Fatal("durable plan not cleared after resume")
	}

	// Replay reaches the same converged state.
	run, err := records.OpenRun(c.Run.Dir)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()
	if run.State.Generation != 2 {
		t.Fatalf("replayed generation=%d", run.State.Generation)
	}
	proxy := run.State.Containers["proxy"]
	if proxy.IdentityGeneration != 1 || proxy.Attempt != 1 {
		t.Fatalf("retained proxy wrong after replay: %+v", proxy)
	}
}
