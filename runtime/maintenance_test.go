package runtime

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"sidecarhandoff/plan"
	"sidecarhandoff/probe"
	"sidecarhandoff/records"
	"sidecarhandoff/state"
)

func waitFor(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("timed out waiting: " + msg)
}

func maintenanceCoordSpec(startup, readiness *plan.ProbePolicy) plan.Spec {
	return plan.Spec{
		UID: "p", Generation: 1, Name: "n", TerminationBudget: time.Second,
		Containers: []plan.Container{
			{Name: "proxy", Role: plan.RoleNativeSidecar, Command: []string{"proxy"}, StartupProbe: startup, ReadinessProbe: readiness},
			{Name: "gate", Role: plan.RoleInit, Command: []string{"gate"}},
			{Name: "app1", Role: plan.RoleApp, Command: []string{"app1"}, DependsOn: []string{"proxy"}},
			{Name: "app2", Role: plan.RoleApp, Command: []string{"app2"}, DependsOn: []string{"proxy", "gate"}},
		},
	}
}

func newMaintenanceCoordinator(t *testing.T, spec plan.Spec, clock probe.Clock) (*Coordinator, *SimStarter, *records.Run) {
	t.Helper()
	run, err := records.CreateRun(t.TempDir(), spec, time.Unix(100, 0).UTC())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { run.Close() })
	starter := &SimStarter{Now: func() time.Time { return clock.Now() }}
	c, err := NewCoordinator(run, starter, nil, clock)
	if err != nil {
		t.Fatal(err)
	}
	c.Probes.Scheduler.Runner = &probe.ScriptedRunner{Results: []bool{true, true, true, true, true, true, true, true}}
	return c, starter, run
}

func readLedgerEvents(t *testing.T, run *records.Run) []state.Event {
	t.Helper()
	opened, err := records.Open(filepath.Join(run.Dir, "events.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	opened.Ledger.Close()
	return opened.Events
}

func identityOf(t *testing.T, c *Coordinator, name string) state.Identity {
	t.Helper()
	var id state.Identity
	c.UnderLock(func(p *state.PodState) {
		var err error
		id, err = p.CurrentIdentity(name)
		if err != nil {
			t.Fatal(err)
		}
	})
	return id
}

func phaseOf(c *Coordinator, name string) state.ContainerPhase {
	var phase state.ContainerPhase
	c.UnderLock(func(p *state.PodState) { phase = p.Containers[name].Phase })
	return phase
}

func containerOf(c *Coordinator, name string) state.ContainerState {
	var out state.ContainerState
	c.UnderLock(func(p *state.PodState) { out = *p.Containers[name] })
	return out
}

// Full lifecycle: maintenance cordons new consumers while existing ones keep
// running, and only a fresh post-maintenance verdict restores admission.
func TestMaintenanceCoordinatesAdmissionAndReadmission(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := probe.RealClock{}
	policy := &plan.ProbePolicy{Kind: "always", Period: 5 * time.Millisecond, Timeout: time.Second}
	c, starter, run := newMaintenanceCoordinator(t, maintenanceCoordSpec(policy, nil), clock)

	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	proxyID := identityOf(t, c, "proxy")
	waitFor(t, func() bool { return phaseOf(c, "proxy") == state.ContainerReady }, "proxy readiness")

	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	app1 := containerOf(c, "app1")
	if app1.Phase != state.ContainerRunning && app1.Phase != state.ContainerReady {
		t.Fatalf("app1 not serving: %s", app1.Phase)
	}
	if phaseOf(c, "app2") != state.ContainerWaiting {
		t.Fatal("app2 should still be waiting on gate")
	}

	// Maintenance begins: proxy stays ready and keeps its process identity.
	if err := c.BeginMaintenance("proxy", "node-drain"); err != nil {
		t.Fatal(err)
	}
	proxy := containerOf(c, "proxy")
	if proxy.Phase != state.ContainerReady || proxy.AdmissionOpen() {
		t.Fatalf("proxy after maintenance: phase=%s open=%v", proxy.Phase, proxy.AdmissionOpen())
	}
	if proxy.Identity(run.State) != proxyID || proxy.PID != starter.Processes[proxyID.String()].PID() {
		t.Fatal("proxy identity or pid changed during maintenance")
	}
	if len(starter.Processes[proxyID.String()].Signals) != 0 {
		t.Fatal("proxy received signals during maintenance")
	}
	app1ID := identityOf(t, c, "app1")
	if len(starter.Processes[app1ID.String()].Signals) != 0 {
		t.Fatal("existing consumer app1 was disrupted")
	}

	// The gate init finishes: app2 would otherwise be eligible, but maintenance
	// must keep it waiting through repeated sweeps.
	gateID := identityOf(t, c, "gate")
	starter.Processes[gateID.String()].Finish(0)
	waitFor(t, func() bool { return phaseOf(c, "gate") == state.ContainerTerminated }, "gate exit")
	for i := 0; i < 5; i++ {
		if _, err := c.StartEligible(ctx); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Millisecond)
	}
	app2 := containerOf(c, "app2")
	if app2.Phase != state.ContainerWaiting || app2.Attempt != 0 {
		t.Fatalf("new consumer admitted during maintenance: phase=%s attempt=%d", app2.Phase, app2.Attempt)
	}

	// Ending maintenance must not itself reopen admission: it lands in the
	// awaiting-readmission state and a fresh probe verdict reopens it.
	if err := c.EndMaintenance(ctx, "proxy"); err != nil {
		t.Fatal(err)
	}
	proxy = containerOf(c, "proxy")
	if !proxy.Maintenance.AwaitingReadmission() {
		t.Fatalf("end maintenance skipped readmission fencing: %+v", proxy.Maintenance)
	}
	waitFor(t, func() bool { return containerOf(c, "proxy").AdmissionOpen() }, "readmission")
	waitFor(t, func() bool {
		_, err := c.StartEligible(ctx)
		ph := phaseOf(c, "app2")
		return err == nil && (ph == state.ContainerRunning || ph == state.ContainerReady)
	}, "app2 start after readmission")

	if containerOf(c, "proxy").Identity(run.State) != proxyID {
		t.Fatal("proxy identity changed after readmission")
	}
	app2ID := identityOf(t, c, "app2")
	if app2ID.Attempt != 1 || app2ID.Container != "app2" {
		t.Fatalf("app2 identity wrong: %s", app2ID)
	}
	var seq uint64
	c.UnderLock(func(p *state.PodState) { seq = p.Sequence })
	if seq < 3 {
		t.Fatal("no maintenance events were committed")
	}
}

// A readiness probe blocked on the fake clock must not readmit on stale
// evidence; only an observation after the window ended reopens admission.
func TestMaintenanceReadinessFenceRequiresFreshObservation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := probe.NewFakeClock(time.Unix(100, 0).UTC())
	readiness := &plan.ProbePolicy{Kind: "always", Period: time.Hour, Timeout: time.Second}
	c, _, _ := newMaintenanceCoordinator(t, maintenanceCoordSpec(nil, readiness), clock)

	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	proxyID := identityOf(t, c, "proxy")
	waitFor(t, func() bool { return phaseOf(c, "proxy") == state.ContainerReady }, "proxy ready")
	if err := c.Probes.Start(ctx, proxyID, "readiness", *readiness, nil); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return !containerOf(c, "proxy").Probes.LastObservedAt.IsZero() }, "first readiness observation")

	if err := c.BeginMaintenance("proxy", "drain"); err != nil {
		t.Fatal(err)
	}
	if err := c.EndMaintenance(ctx, "proxy"); err != nil {
		t.Fatal(err)
	}
	if containerOf(c, "proxy").AdmissionOpen() {
		t.Fatal("admission restored without a fresh observation")
	}
	c.UnderLock(func(*state.PodState) {
		if err := c.Machine.Readmit(proxyID); err == nil {
			t.Fatal("stale readiness verdict accepted as readmission")
		}
	})

	clock.Advance(time.Hour)
	waitFor(t, func() bool { return containerOf(c, "proxy").AdmissionOpen() }, "fresh-observation readmission")
}

// A sidecar without probes has no stale verdict to guard against: ending
// maintenance reopens admission immediately.
func TestMaintenanceProbelessReadmitsOnEnd(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := probe.RealClock{}
	c, _, _ := newMaintenanceCoordinator(t, maintenanceCoordSpec(nil, nil), clock)
	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return phaseOf(c, "proxy") == state.ContainerReady }, "proxy ready")
	if err := c.BeginMaintenance("proxy", "drain"); err != nil {
		t.Fatal(err)
	}
	if err := c.EndMaintenance(ctx, "proxy"); err != nil {
		t.Fatal(err)
	}
	if !containerOf(c, "proxy").AdmissionOpen() {
		t.Fatal("probe-less sidecar not readmitted when maintenance ended")
	}
}

// If the sidecar really exits during maintenance, the ordinary exit path
// applies; existing consumers are not stopped, and the ledger retains both the
// maintenance history and the exit receipt's effective identity.
func TestMaintenanceRealExitFollowsOriginalDependencyPath(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := probe.RealClock{}
	policy := &plan.ProbePolicy{Kind: "always", Period: 5 * time.Millisecond, Timeout: time.Second}
	c, starter, run := newMaintenanceCoordinator(t, maintenanceCoordSpec(policy, nil), clock)
	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	proxyID := identityOf(t, c, "proxy")
	waitFor(t, func() bool { return phaseOf(c, "proxy") == state.ContainerReady }, "proxy ready")
	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	app1ID := identityOf(t, c, "app1")

	if err := c.BeginMaintenance("proxy", "drain"); err != nil {
		t.Fatal(err)
	}
	starter.Processes[proxyID.String()].Finish(1)
	waitFor(t, func() bool { return phaseOf(c, "proxy") == state.ContainerTerminated }, "proxy exit")

	proxy := containerOf(c, "proxy")
	if proxy.PID != 0 || proxy.LastExit == nil || proxy.LastExit.Identity != proxyID {
		t.Fatalf("exit not processed with original identity: %+v", proxy)
	}
	if proxy.Maintenance == nil {
		t.Fatal("maintenance history lost on exit")
	}
	c.UnderLock(func(p *state.PodState) {
		if _, ok := c.Handles["proxy"]; ok {
			t.Fatal("proxy handle retained after exit")
		}
	})
	if len(starter.Processes[app1ID.String()].Signals) != 0 {
		t.Fatal("existing consumer stopped after its maintained sidecar exited")
	}
	if phase := phaseOf(c, "app1"); phase != state.ContainerRunning && phase != state.ContainerReady {
		t.Fatalf("existing consumer disrupted: %s", phase)
	}

	// Reopen: replay must retain maintenance state and the effective identity.
	dir := run.Dir
	if err := run.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := records.OpenRun(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	rp := reopened.State.Containers["proxy"]
	if rp.Maintenance == nil || rp.LastExit == nil || rp.LastExit.Identity != proxyID {
		t.Fatalf("reopen lost maintenance/identity: %+v", rp)
	}
	if err := records.VerifyContiguous(readLedgerEvents(t, reopened), 1); err != nil {
		t.Fatal(err)
	}
}

// Reopening while maintenance is awaiting readmission preserves both the
// maintenance window and the attempt identity, and a fresh coordinator can then
// complete readmission on that same identity.
func TestMaintenanceStateAndIdentitySurviveReopen(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := probe.RealClock{}
	policy := &plan.ProbePolicy{Kind: "always", Period: 5 * time.Millisecond, Timeout: time.Second}
	c, _, run := newMaintenanceCoordinator(t, maintenanceCoordSpec(policy, nil), clock)
	if _, err := c.StartEligible(ctx); err != nil {
		t.Fatal(err)
	}
	proxyID := identityOf(t, c, "proxy")
	waitFor(t, func() bool { return phaseOf(c, "proxy") == state.ContainerReady }, "proxy ready")
	if err := c.BeginMaintenance("proxy", "drain"); err != nil {
		t.Fatal(err)
	}
	if err := c.EndMaintenance(ctx, "proxy"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		mt := containerOf(c, "proxy").Maintenance
		return mt != nil && !mt.ReadmittedAt.IsZero()
	}, "first coordinator readmission")
	// Re-enter maintenance and leave it awaiting before closing.
	if err := c.BeginMaintenance("proxy", "drain-2"); err != nil {
		t.Fatal(err)
	}
	if err := c.EndMaintenance(ctx, "proxy"); err != nil {
		t.Fatal(err)
	}
	dir := run.Dir
	if err := run.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := records.OpenRun(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	rp := reopened.State.Containers["proxy"]
	if rp.Maintenance == nil || !rp.Maintenance.AwaitingReadmission() || rp.Maintenance.Fence != 2 {
		t.Fatalf("reopen did not preserve awaiting maintenance: %+v", rp.Maintenance)
	}
	if rp.Identity(reopened.State) != proxyID {
		t.Fatalf("reopen did not preserve effective identity: %s", rp.Identity(reopened.State))
	}

	c2, err := NewCoordinator(reopened, &SimStarter{Now: clock.Now}, nil, clock)
	if err != nil {
		t.Fatal(err)
	}
	c2.Probes.Scheduler.Runner = &probe.ScriptedRunner{Results: []bool{true}}
	if err := c2.Probes.Start(ctx, proxyID, "startup", *policy, nil); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return containerOf(c2, "proxy").AdmissionOpen() }, "readmission after reopen")
	if containerOf(c2, "proxy").Identity(reopened.State) != proxyID {
		t.Fatal("identity changed across reopen readmission")
	}
}
