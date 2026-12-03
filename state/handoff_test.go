package state

import (
	"strings"
	"testing"
	"time"

	"sidecarhandoff/plan"
)

func handoffSpec(gen int64) plan.Spec {
	return plan.Spec{UID: "pod", Generation: gen, Name: "n", TerminationBudget: time.Second, Containers: []plan.Container{
		{Name: "proxy", Role: plan.RoleNativeSidecar, Command: []string{"proxy"}},
		{Name: "app", Role: plan.RoleApp, Command: []string{"app"}, DependsOn: []string{"proxy"}},
	}}
}

func newHandoffMachine(t *testing.T, now time.Time) *Machine {
	t.Helper()
	p, err := NewPod(handoffSpec(1), now)
	if err != nil {
		t.Fatal(err)
	}
	m := &Machine{Pod: p, Now: func() time.Time { return now }}
	e, _ := NewEvent(now, EventPodCreated, nil)
	if err = m.Commit(e); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestHandoffKeepsIdentityGenerationOfRetainedProcess(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	m := newHandoffMachine(t, now)
	keptID, err := m.Start("proxy", 11)
	if err != nil {
		t.Fatal(err)
	}
	if err = m.Ready(keptID); err != nil {
		t.Fatal(err)
	}
	payload := HandoffPayload{
		FromGeneration: 1, ToGeneration: 2, SpecDigest: "d",
		Keep:    []string{"proxy"},
		Replace: []string{"app"},
	}
	if err = m.Handoff(payload); err != nil {
		t.Fatal(err)
	}
	if m.Pod.Generation != 2 {
		t.Fatalf("pod generation=%d", m.Pod.Generation)
	}
	got, err := m.Pod.CurrentIdentity("proxy")
	if err != nil {
		t.Fatal(err)
	}
	if got != keptID || got.PodGeneration != 1 {
		t.Fatalf("retained process lost old identity: got %s want %s", got, keptID)
	}
	// Old facts stay attributed to the original generation.
	if m.Pod.Containers["proxy"].IdentityGeneration != 1 {
		t.Fatal("retained container identity generation moved")
	}
	// A new probe on the retained process still uses the retained identity.
	if err = m.Probe(keptID, "readiness", true, ""); err != nil {
		t.Fatal(err)
	}
	// Replacement slot re-arms under the new generation.
	app := m.Pod.Containers["app"]
	if app.Phase != ContainerWaiting || app.IdentityGeneration != 2 {
		t.Fatalf("app not re-armed: %+v", app)
	}
	newID, err := m.Start("app", 22)
	if err != nil {
		t.Fatal(err)
	}
	if newID.PodGeneration != 2 || newID.Attempt != 1 {
		t.Fatalf("replacement identity wrong: %s", newID)
	}
}

func TestHandoffRejectsLiveRetiredAttempt(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	m := newHandoffMachine(t, now)
	id, err := m.Start("app", 33)
	if err != nil {
		t.Fatal(err)
	}
	payload := HandoffPayload{FromGeneration: 1, ToGeneration: 2, SpecDigest: "d", Keep: []string{"proxy"}, Replace: []string{"app"}}
	if err = m.Handoff(payload); err == nil || !strings.Contains(err.Error(), "still live") {
		t.Fatalf("live replacement accepted: %v", err)
	}
	if m.Pod.Generation != 1 {
		t.Fatal("generation advanced on rejected handoff")
	}
	// After the old attempt exits, the same handoff commits.
	if err = m.Stop(id, "test", ""); err != nil {
		t.Fatal(err)
	}
	if err = m.Exit(ExitReceipt{Identity: id, ExitCode: 0, ObservedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err = m.Handoff(payload); err != nil {
		t.Fatal(err)
	}
}

func TestHandoffAddsAndRemovesContainers(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	m := newHandoffMachine(t, now)
	id, _ := m.Start("proxy", 11)
	if err := m.Ready(id); err != nil {
		t.Fatal(err)
	}
	payload := HandoffPayload{
		FromGeneration: 1, ToGeneration: 2, SpecDigest: "d",
		Keep:    []string{"proxy"},
		Added:   []string{"newside"},
		Removed: []string{"app"},
		Roles:   map[string]string{"newside": string(plan.RoleSidecar)},
	}
	if err := m.Handoff(payload); err != nil {
		t.Fatal(err)
	}
	if m.Pod.Containers["app"] != nil {
		t.Fatal("removed container still present")
	}
	c := m.Pod.Containers["newside"]
	if c == nil || c.Phase != ContainerWaiting || c.IdentityGeneration != 2 || c.Role != plan.RoleSidecar {
		t.Fatalf("added container wrong: %+v", c)
	}
}

func TestHandoffFencingRejectsOldAndFutureGenerations(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	m := newHandoffMachine(t, now)
	id, _ := m.Start("proxy", 11)
	_ = m.Ready(id)
	payload := HandoffPayload{FromGeneration: 1, ToGeneration: 2, SpecDigest: "d", Keep: []string{"proxy"}, Replace: []string{"app"}}
	if err := m.Handoff(payload); err != nil {
		t.Fatal(err)
	}
	old := id
	old.Attempt = 9
	if err := m.Probe(old, "startup", true, ""); err == nil {
		t.Fatal("stale retained identity probe accepted after handoff")
	}
	future := id
	future.PodGeneration = 5
	if err := m.Probe(future, "readiness", true, ""); err == nil {
		t.Fatal("future generation probe accepted")
	}
}

func TestHandoffRejectsNonIncreasingGeneration(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	m := newHandoffMachine(t, now)
	payload := HandoffPayload{FromGeneration: 1, ToGeneration: 1, SpecDigest: "d", Keep: []string{"proxy", "app"}}
	if err := m.Handoff(payload); err == nil {
		t.Fatal("non-increasing handoff accepted")
	}
}
