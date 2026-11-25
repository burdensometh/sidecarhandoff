package state

import (
	"sidecarhandoff/plan"
	"testing"
	"time"
)

func stateSpec() plan.Spec {
	return plan.Spec{UID: "pod", Generation: 2, Name: "n", TerminationBudget: time.Second, Containers: []plan.Container{{Name: "app", Role: plan.RoleApp, Command: []string{"true"}}}}
}
func TestMachineAttemptIdentityFencesStaleProbe(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	p, err := NewPod(stateSpec(), now)
	if err != nil {
		t.Fatal(err)
	}
	m := Machine{Pod: p, Now: func() time.Time { return now }}
	e, _ := NewEvent(now, EventPodCreated, nil)
	if err = m.Commit(e); err != nil {
		t.Fatal(err)
	}
	id, err := m.Start("app", 10)
	if err != nil {
		t.Fatal(err)
	}
	if err = m.Probe(id, "startup", true, ""); err != nil {
		t.Fatal(err)
	}
	stale := id
	stale.Attempt = 99
	if err = m.Probe(stale, "startup", true, ""); err == nil {
		t.Fatal("stale probe accepted")
	}
	if m.Pod.Containers["app"].Probes.StartupSuccess != 1 {
		t.Fatal("counter changed")
	}
}
func TestExitReceiptIsIdentityScoped(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	p, _ := NewPod(stateSpec(), now)
	m := Machine{Pod: p, Now: func() time.Time { return now }}
	e, _ := NewEvent(now, EventPodCreated, nil)
	_ = m.Commit(e)
	id, _ := m.Start("app", 10)
	wrong := id
	wrong.PodGeneration++
	if err := m.Exit(ExitReceipt{Identity: wrong, ExitCode: 0, ObservedAt: now}); err == nil {
		t.Fatal("foreign exit accepted")
	}
	if err := m.Exit(ExitReceipt{Identity: id, ExitCode: 0, ObservedAt: now}); err != nil {
		t.Fatal(err)
	}
	if m.Pod.Containers["app"].PID != 0 || m.Pod.Containers["app"].Phase != ContainerTerminated {
		t.Fatal(m.Pod.Containers["app"])
	}
}
func TestDeadlineImmutable(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	p, _ := NewPod(stateSpec(), now)
	m := Machine{Pod: p, Now: func() time.Time { return now }}
	e, _ := NewEvent(now, EventPodCreated, nil)
	_ = m.Commit(e)
	if err := m.Deadline(now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := m.Deadline(now.Add(2 * time.Second)); err == nil {
		t.Fatal("deadline changed")
	}
}
