package state

import (
	"testing"
	"time"
)

func TestViewReportsMaintenanceAsBlockedWhileProviderStaysReady(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	m, id, _ := newMaintenanceMachine(t, &now)
	spec := maintenanceSpec()

	before, err := View(spec, m.Pod, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(before.Blocking["app"]) != 0 {
		t.Fatalf("app blocked before maintenance: %v", before.Blocking)
	}

	if err = m.BeginMaintenance(id, "drain"); err != nil {
		t.Fatal(err)
	}
	during, err := View(spec, m.Pod, now)
	if err != nil {
		t.Fatal(err)
	}
	var sideView *ContainerView
	for i := range during.Containers {
		if during.Containers[i].Name == "side" {
			sideView = &during.Containers[i]
		}
	}
	if sideView == nil || !sideView.Ready || sideView.Maintenance == nil || !sideView.Maintenance.Active() {
		t.Fatalf("provider view wrong: %+v", sideView)
	}
	if got := during.Blocking["app"]; len(got) != 1 || got[0] != "side" {
		t.Fatalf("new consumer not blocked by maintained provider: %v", got)
	}

	// Ending maintenance keeps the block in place pending readmission.
	now = now.Add(time.Minute)
	if err = m.EndMaintenance(id); err != nil {
		t.Fatal(err)
	}
	ended, err := View(spec, m.Pod, now)
	if err != nil {
		t.Fatal(err)
	}
	if got := ended.Blocking["app"]; len(got) != 1 || got[0] != "side" {
		t.Fatalf("block lifted before readmission: %v", got)
	}

	// A fresh verdict and readmission clear the block.
	if err = m.Probe(id, "readiness", true, ""); err != nil {
		t.Fatal(err)
	}
	if err = m.Readmit(id); err != nil {
		t.Fatal(err)
	}
	after, err := View(spec, m.Pod, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(after.Blocking["app"]) != 0 {
		t.Fatalf("block persists after readmission: %v", after.Blocking)
	}
}

func TestCheckInvariantsFlagsMaintenanceOnWrongRole(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	p, err := NewPod(maintenanceSpec(), now)
	if err != nil {
		t.Fatal(err)
	}
	// Hand-craft an invalid state that the event stream would never produce.
	app := p.Containers["app"]
	app.Attempt = 1
	app.PID = 5
	app.Phase = ContainerReady
	app.Maintenance = &Maintenance{StartedAt: now, Fence: 1}
	issues := CheckInvariants(maintenanceSpec(), p)
	var found bool
	for _, is := range issues {
		if is.Container == "app" && is.Code == "maintenance-role" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected maintenance-role issue, got %+v", issues)
	}
}
