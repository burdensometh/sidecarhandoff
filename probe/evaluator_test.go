package probe

import (
	"context"
	"sidecarhandoff/plan"
	"sidecarhandoff/state"
	"testing"
	"time"
)

func TestEvaluateConsecutiveThreshold(t *testing.T) {
	c := &state.ContainerState{}
	p := plan.ProbePolicy{SuccessThreshold: 2, FailureThreshold: 2}
	if Evaluate(c, p, "startup", true).Ready {
		t.Fatal("ready too early")
	}
	c.Probes.StartupSuccess = 1
	if !Evaluate(c, p, "startup", true).Ready {
		t.Fatal("not ready")
	}
	c.Probes.StartupSuccess = 0
	c.Probes.StartupFailure = 1
	if !Evaluate(c, p, "startup", false).ReachedFailure {
		t.Fatal("failure threshold missed")
	}
}
func TestSchedulerPreservesIdentity(t *testing.T) {
	clock := NewFakeClock(time.Unix(5, 0).UTC())
	runner := &ScriptedRunner{Results: []bool{true}, Messages: []string{"ok"}}
	s := Scheduler{Clock: clock, Runner: runner}
	id := state.Identity{PodUID: "p", PodGeneration: 1, Container: "c", Attempt: 2}
	obs, err := s.Observe(context.Background(), id, "startup", plan.ProbePolicy{Kind: "always", Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if obs.Identity != id || !obs.Success || obs.At != clock.Now() {
		t.Fatal(obs)
	}
}
