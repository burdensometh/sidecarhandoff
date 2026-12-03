package state

import (
	"testing"
	"time"

	"sidecarhandoff/plan"
)

func maintenanceSpec() plan.Spec {
	return plan.Spec{
		UID: "pod", Generation: 2, Name: "n", TerminationBudget: time.Second,
		Containers: []plan.Container{
			{Name: "side", Role: plan.RoleSidecar, Command: []string{"true"}},
			{Name: "app", Role: plan.RoleApp, Command: []string{"true"}, DependsOn: []string{"side"}},
		},
	}
}

func newMaintenanceMachine(t *testing.T, now *time.Time) (*Machine, Identity, *[]Event) {
	t.Helper()
	p, err := NewPod(maintenanceSpec(), *now)
	if err != nil {
		t.Fatal(err)
	}
	var recorded []Event
	m := &Machine{Pod: p, Now: func() time.Time { return *now }, Sink: func(e Event) error { recorded = append(recorded, e); return nil }}
	e, _ := NewEvent(*now, EventPodCreated, nil)
	if err = m.Commit(e); err != nil {
		t.Fatal(err)
	}
	id, err := m.Start("side", 10)
	if err != nil {
		t.Fatal(err)
	}
	if err = m.Ready(id); err != nil {
		t.Fatal(err)
	}
	return m, id, &recorded
}

// replayMachine rebuilds pod state by feeding every committed event through Apply.
func replayMachine(t *testing.T, recorded []Event) *PodState {
	t.Helper()
	base, err := NewPod(maintenanceSpec(), time.Unix(0, 0).UTC())
	if err != nil {
		t.Fatal(err)
	}
	out := base.Clone()
	for _, e := range recorded {
		if err = Apply(out, e); err != nil {
			t.Fatalf("replay event %d: %v", e.Sequence, err)
		}
	}
	return out
}

func TestMaintenanceCordonsAdmissionButKeepsServing(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	m, id, _ := newMaintenanceMachine(t, &now)
	cs := m.Pod.Containers["side"]
	if !cs.AdmissionOpen() || cs.Phase != ContainerReady {
		t.Fatalf("precondition: open=%v phase=%s", cs.AdmissionOpen(), cs.Phase)
	}
	if err := m.BeginMaintenance(id, "node-drain"); err != nil {
		t.Fatal(err)
	}
	cs = m.Pod.Containers["side"]
	// Phase and readiness evidence are untouched: existing consumers keep being served.
	if cs.Phase != ContainerReady || cs.PID != 10 {
		t.Fatalf("maintenance disrupted serving: phase=%s pid=%d", cs.Phase, cs.PID)
	}
	if cs.AdmissionOpen() || cs.Maintenance == nil || !cs.Maintenance.Active() || cs.Maintenance.Fence != 1 {
		t.Fatalf("admission not cordoned: %+v", cs.Maintenance)
	}
	if cs.Maintenance.Reason != "node-drain" || !cs.Maintenance.StartedAt.Equal(now) {
		t.Fatalf("maintenance metadata wrong: %+v", cs.Maintenance)
	}
}

func TestEndingMaintenanceDoesNotRestoreAdmissionOnStaleEvidence(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	m, id, _ := newMaintenanceMachine(t, &now)
	if err := m.BeginMaintenance(id, ""); err != nil {
		t.Fatal(err)
	}
	// A probe observed while maintenance is active (before it ends) is stale evidence.
	if err := m.Probe(id, "readiness", true, ""); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	if err := m.EndMaintenance(id); err != nil {
		t.Fatal(err)
	}
	cs := m.Pod.Containers["side"]
	if !cs.Maintenance.AwaitingReadmission() {
		t.Fatalf("expected awaiting readmission: %+v", cs.Maintenance)
	}
	if cs.AdmissionOpen() {
		t.Fatal("admission reopened immediately when maintenance ended")
	}
	// The pre-end probe verdict must be rejected as a readmission authorization.
	if err := m.Readmit(id); err == nil {
		t.Fatal("stale probe result restored admission early")
	}
	cs = m.Pod.Containers["side"]
	if !cs.Maintenance.AwaitingReadmission() || cs.AdmissionOpen() {
		t.Fatalf("state changed after rejected readmission: %+v", cs.Maintenance)
	}
	// A fresh probe after the window ends authorizes readmission.
	if err := m.Probe(id, "readiness", true, ""); err != nil {
		t.Fatal(err)
	}
	if err := m.Readmit(id); err != nil {
		t.Fatal(err)
	}
	cs = m.Pod.Containers["side"]
	if !cs.AdmissionOpen() || cs.Maintenance.ReadmittedAt.IsZero() {
		t.Fatalf("admission still closed after fresh verdict: %+v", cs.Maintenance)
	}
}

func TestMaintenanceRejectsNonSidecarAndWrongLifecycle(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	p, _ := NewPod(maintenanceSpec(), now)
	m := &Machine{Pod: p, Now: func() time.Time { return now }}
	e, _ := NewEvent(now, EventPodCreated, nil)
	_ = m.Commit(e)
	appID, err := m.Start("app", 20)
	if err != nil {
		t.Fatal(err)
	}
	if err = m.BeginMaintenance(appID, ""); err == nil {
		t.Fatal("app accepted into maintenance")
	}
	sideID, err := m.Start("side", 10)
	if err != nil {
		t.Fatal(err)
	}
	if err = m.BeginMaintenance(sideID, ""); err != nil {
		t.Fatal(err)
	}
	if err = m.BeginMaintenance(sideID, "again"); err == nil {
		t.Fatal("duplicate active maintenance accepted")
	}
	if err = m.Readmit(sideID); err == nil {
		t.Fatal("readmission accepted while maintenance still active")
	}
}

func TestMaintenanceEndedRequiresActiveWindow(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	m, id, _ := newMaintenanceMachine(t, &now)
	if err := m.EndMaintenance(id); err == nil {
		t.Fatal("end accepted without active maintenance")
	}
}

func TestMaintenanceFenceBumpsAcrossCycles(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	m, id, _ := newMaintenanceMachine(t, &now)
	if err := m.BeginMaintenance(id, "first"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	if err := m.EndMaintenance(id); err != nil {
		t.Fatal(err)
	}
	// Probe-less machine here: no probe observation recorded, so direct readmit is allowed.
	if err := m.Readmit(id); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	if err := m.BeginMaintenance(id, "second"); err != nil {
		t.Fatal(err)
	}
	cs := m.Pod.Containers["side"]
	if cs.Maintenance.Fence != 2 || !cs.Maintenance.Active() {
		t.Fatalf("fence did not advance: %+v", cs.Maintenance)
	}
}

func TestMaintenanceResetOnNewAttempt(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	m, id, _ := newMaintenanceMachine(t, &now)
	if err := m.BeginMaintenance(id, "drain"); err != nil {
		t.Fatal(err)
	}
	// The sidecar really exits: original dependency/exit handling still applies.
	if err := m.Exit(ExitReceipt{Identity: id, ExitCode: 1, ObservedAt: now}); err != nil {
		t.Fatal(err)
	}
	cs := m.Pod.Containers["side"]
	if cs.Phase != ContainerTerminated || cs.PID != 0 {
		t.Fatalf("exit not processed normally: %+v", cs)
	}
	// A replacement attempt starts as a fresh identity with open admission.
	next, err := m.Start("side", 11)
	if err != nil {
		t.Fatal(err)
	}
	if next.Attempt != id.Attempt+1 {
		t.Fatalf("attempt jump: %d", next.Attempt)
	}
	cs = m.Pod.Containers["side"]
	if cs.Maintenance != nil || !cs.AdmissionOpen() {
		t.Fatalf("maintenance leaked into new attempt: %+v", cs.Maintenance)
	}
}

func TestStaleIdentityCannotDriveMaintenance(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	m, id, _ := newMaintenanceMachine(t, &now)
	stale := id
	stale.Attempt = id.Attempt + 5
	if err := m.BeginMaintenance(stale, ""); err == nil {
		t.Fatal("stale identity began maintenance")
	}
	if err := m.BeginMaintenance(id, ""); err != nil {
		t.Fatal(err)
	}
	if err := m.EndMaintenance(stale); err == nil {
		t.Fatal("stale identity ended maintenance")
	}
}

func TestMaintenanceSurvivesReplay(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	m, id, recorded := newMaintenanceMachine(t, &now)
	if err := m.BeginMaintenance(id, "drain"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(30 * time.Second)
	if err := m.EndMaintenance(id); err != nil {
		t.Fatal(err)
	}
	replayed := replayMachine(t, *recorded)
	cs := replayed.Containers["side"]
	if cs.Maintenance == nil || cs.Maintenance.Active() || !cs.Maintenance.AwaitingReadmission() {
		t.Fatalf("maintenance state lost on replay: %+v", cs.Maintenance)
	}
	if cs.Maintenance.Fence != 1 || cs.Identity(replayed) != id {
		t.Fatalf("replayed maintenance/identity wrong: %+v id=%s", cs.Maintenance, cs.Identity(replayed))
	}
}
