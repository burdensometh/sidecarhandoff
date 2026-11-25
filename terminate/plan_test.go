package terminate

import (
	"sidecarhandoff/plan"
	"sidecarhandoff/state"
	"testing"
	"time"
)

func termSpec() plan.Spec {
	return plan.Spec{UID: "p", Generation: 1, Name: "n", TerminationBudget: 10 * time.Second, Containers: []plan.Container{{Name: "proxy", Role: plan.RoleNativeSidecar, Command: []string{"x"}, StopWeight: 2}, {Name: "app", Role: plan.RoleApp, Command: []string{"x"}, DependsOn: []string{"proxy"}, StopWeight: 1}}}
}
func TestBuildStopsDependantsBeforeProviders(t *testing.T) {
	now := time.Unix(10, 0).UTC()
	s := termSpec()
	p, _ := state.NewPod(s, now)
	for name, c := range p.Containers {
		c.Attempt = 1
		c.PID = 1
		c.Phase = state.ContainerReady
		p.Containers[name] = c
	}
	got, err := Build(s, p, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Stops) != 2 || got.Stops[0].Container != "app" || got.Stops[1].Container != "proxy" {
		t.Fatal(got.Stops)
	}
	if got.Stops[1].HardDeadline != got.Deadline {
		t.Fatal("last provider does not own final deadline")
	}
}
func TestBuildKeepsExistingAbsoluteDeadline(t *testing.T) {
	now := time.Unix(10, 0).UTC()
	s := termSpec()
	p, _ := state.NewPod(s, now)
	p.TerminationDeadline = now.Add(time.Second)
	for _, c := range p.Containers {
		c.Attempt = 1
		c.Phase = state.ContainerReady
	}
	got, err := Build(s, p, now.Add(500*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if got.Deadline != p.TerminationDeadline {
		t.Fatalf("deadline reset: %s", got.Deadline)
	}
}
