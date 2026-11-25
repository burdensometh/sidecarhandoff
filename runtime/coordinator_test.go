package runtime

import (
	"context"
	"testing"
	"time"

	"sidecarhandoff/plan"
	"sidecarhandoff/records"
	"sidecarhandoff/state"
)

func TestNativeSidecarMustBeReadyBeforeAppStarts(t *testing.T) {
	spec := plan.Spec{
		UID: "p", Generation: 1, Name: "n", TerminationBudget: time.Second,
		Containers: []plan.Container{
			{Name: "proxy", Role: plan.RoleNativeSidecar, Command: []string{"proxy"}, StartupProbe: &plan.ProbePolicy{Kind: "exec", Command: []string{"false"}, Period: time.Hour, Timeout: time.Second}},
			{Name: "app", Role: plan.RoleApp, Command: []string{"app"}, DependsOn: []string{"proxy"}},
		},
	}
	run, err := records.CreateRun(t.TempDir(), spec, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()
	coordinator, err := NewCoordinator(run, &SimStarter{}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	started, err := coordinator.StartEligible(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(started) != 1 || started[0] != "proxy" {
		t.Fatalf("started before proxy readiness: %v", started)
	}
	if got := coordinator.Machine.Pod.Containers["app"].Phase; got != state.ContainerWaiting {
		t.Fatalf("app phase=%s", got)
	}
}
