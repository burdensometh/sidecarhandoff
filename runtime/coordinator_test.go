package runtime

import (
	"context"
	"strings"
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

func TestCoordinatorPlannerCachesWavesAcrossScans(t *testing.T) {
	spec := plan.Spec{
		UID: "p", Generation: 1, Name: "n", TerminationBudget: time.Second,
		Containers: []plan.Container{
			{Name: "init", Role: plan.RoleInit, Command: []string{"true"}},
			{Name: "proxy", Role: plan.RoleNativeSidecar, Command: []string{"proxy"}, DependsOn: []string{"init"}},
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
	if coordinator.Planner == nil || coordinator.Planner.UID() != "p" || coordinator.Planner.Generation() != 1 {
		t.Fatal("coordinator did not initialize an identity-scoped planner")
	}

	want, err := plan.Waves(spec)
	if err != nil {
		t.Fatal(err)
	}
	// Repeated eligibility scans must keep returning the identical plan from
	// the cached planner rather than rescanning all edges.
	for i := 0; i < 3; i++ {
		got, err := coordinator.Planner.Waves(run.Spec)
		if err != nil {
			t.Fatal(err)
		}
		if wavesKey(got) != wavesKey(want) {
			t.Fatalf("scan %d planner waves=%v want %v", i, got, want)
		}
	}

	// A new generation invalidates the cache and rebuilds immediately.
	revised := spec.Clone()
	revised.Generation = 2
	revised.Containers[2].DependsOn = []string{"init"}
	got, err := coordinator.Planner.Waves(revised)
	if err != nil {
		t.Fatal(err)
	}
	want, err = plan.Waves(revised)
	if err != nil {
		t.Fatal(err)
	}
	if wavesKey(got) != wavesKey(want) {
		t.Fatalf("post-invalidation waves=%v want %v", got, want)
	}
	if coordinator.Planner.Generation() != 2 {
		t.Fatalf("planner still caches generation 1")
	}
}

func wavesKey(waves []plan.Wave) string {
	var parts []string
	for _, w := range waves {
		parts = append(parts, strings.Join(w.Containers, ","))
	}
	return strings.Join(parts, ";")
}
