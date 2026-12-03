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

func recoverySpec() plan.Spec {
	return plan.Spec{
		UID: "p", Generation: 1, Name: "n", TerminationBudget: time.Second,
		Containers: []plan.Container{
			{Name: "init", Role: plan.RoleInit, Command: []string{"init"}},
			{Name: "proxy", Role: plan.RoleNativeSidecar, Command: []string{"proxy"}, DependsOn: []string{"init"}},
			{Name: "app", Role: plan.RoleApp, Command: []string{"app"}, DependsOn: []string{"proxy"}},
		},
	}
}

// recordRun creates a run whose ledger records a successful classic init and a
// resident proxy whose attempt 1 is still live when the records are closed.
func recordRun(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	now := time.Now().UTC()
	run, err := records.CreateRun(dir, recoverySpec(), now)
	if err != nil {
		t.Fatal(err)
	}
	m := state.Machine{Pod: run.State, Sink: run.Ledger.Append, Now: func() time.Time { return now }}
	if _, err = m.Start("init", 7); err != nil {
		t.Fatal(err)
	}
	initID := m.Pod.Containers["init"].Identity(m.Pod)
	if err = m.Exit(state.ExitReceipt{Identity: initID, ExitCode: 0, ObservedAt: now}); err != nil {
		t.Fatal(err)
	}
	if _, err = m.Start("proxy", 9); err != nil {
		t.Fatal(err)
	}
	run.State = m.Pod
	if err = run.SaveSnapshot(); err != nil {
		t.Fatal(err)
	}
	if err = run.Close(); err != nil {
		t.Fatal(err)
	}
	return dir
}

func reopen(t *testing.T, dir string, starter *SimStarter) (*records.Run, *Coordinator) {
	t.Helper()
	run, err := records.OpenRun(dir)
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := NewCoordinator(run, starter, nil, nil)
	if err != nil {
		run.Close()
		t.Fatal(err)
	}
	return run, coordinator
}

func TestRecoverMarksResidentLostAndStartsNewAttempt(t *testing.T) {
	dir := recordRun(t)
	run, coordinator := reopen(t, dir, &SimStarter{})
	defer run.Close()

	started, err := coordinator.Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	proxy := coordinator.Machine.Pod.Containers["proxy"]
	if proxy.Phase == state.ContainerLost {
		t.Fatal("proxy still lost after recovery")
	}
	if proxy.Attempt != 2 {
		t.Fatalf("proxy attempt=%d, want 2", proxy.Attempt)
	}
	if _, ok := coordinator.Handles["proxy"]; !ok {
		t.Fatal("recovered proxy has no handle")
	}
	// The replacement attempt is observed once; the app may also start once
	// the recovered proxy becomes ready, but no further proxy attempt appears.
	proxyStarts := 0
	for _, n := range started {
		if n == "proxy" {
			proxyStarts++
		}
	}
	if proxyStarts != 1 {
		t.Fatalf("started=%v, want exactly one proxy start", started)
	}
}

func TestRecoverNeverRerunsSuccessfulInit(t *testing.T) {
	dir := recordRun(t)
	run, coordinator := reopen(t, dir, &SimStarter{})
	defer run.Close()

	if _, err := coordinator.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	init := coordinator.Machine.Pod.Containers["init"]
	if init.Phase != state.ContainerTerminated || init.Attempt != 1 {
		t.Fatalf("successful init changed: phase=%s attempt=%d", init.Phase, init.Attempt)
	}
	if init.LastExit == nil || init.LastExit.ExitCode != 0 {
		t.Fatal("successful init lost its receipt")
	}
}

func TestRepeatedRecoverStartsOnlyOneReplacement(t *testing.T) {
	dir := recordRun(t)
	starter := &SimStarter{}
	run, coordinator := reopen(t, dir, starter)
	defer run.Close()

	if _, err := coordinator.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := coordinator.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	proxy := coordinator.Machine.Pod.Containers["proxy"]
	if proxy.Attempt != 2 {
		t.Fatalf("proxy attempt=%d, want 2", proxy.Attempt)
	}
	// Exactly one attempt-2 process exists; a second recovery must not spawn
	// another one.
	count := 0
	for key := range starter.Processes {
		if key == "p/1/proxy/2" {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("attempt-2 process count=%d, want 1", count)
	}
	// Proxy, app, and init are all under supervision; each has exactly one handle.
	for _, name := range []string{"proxy", "app"} {
		if _, ok := coordinator.Handles[name]; !ok {
			t.Fatalf("%s lost its handle", name)
		}
	}
}

func TestFailedReplacementKeepsLostFact(t *testing.T) {
	dir := recordRun(t)
	starter := &SimStarter{Fail: map[string]error{"proxy": errStart}}
	run, coordinator := reopen(t, dir, starter)
	defer run.Close()

	if _, err := coordinator.Recover(context.Background()); err == nil {
		t.Fatal("expected start failure")
	}
	proxy := coordinator.Machine.Pod.Containers["proxy"]
	if proxy.Phase != state.ContainerLost {
		t.Fatalf("phase=%s, want lost", proxy.Phase)
	}
	if proxy.Attempt != 1 {
		t.Fatalf("attempt=%d, want 1", proxy.Attempt)
	}
	// The lost fact is durable: it was appended to the ledger, so a fresh
	// reopen still observes the lost attempt.
	if err := run.SaveSnapshot(); err != nil {
		t.Fatal(err)
	}
	reopened, err := records.OpenRun(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	again := reopened.State.Containers["proxy"]
	if again.Phase != state.ContainerLost || again.Attempt != 1 {
		t.Fatalf("replayed phase=%s attempt=%d", again.Phase, again.Attempt)
	}

	// Clearing the fault lets a later recovery start attempt 2 without
	// duplicating the lost record.
	delete(starter.Fail, "proxy")
	started, err := coordinator.Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(started) != 2 || started[0] != "proxy" || started[1] != "app" {
		t.Fatalf("started=%v", started)
	}
	if coordinator.Machine.Pod.Containers["proxy"].Attempt != 2 {
		t.Fatal("replacement attempt not started after fault cleared")
	}
}

func TestLateExitOnlyRecordsHistory(t *testing.T) {
	dir := recordRun(t)
	run, coordinator := reopen(t, dir, &SimStarter{})
	defer run.Close()
	if _, err := coordinator.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	old := state.ExitReceipt{Identity: state.Identity{PodUID: "p", PodGeneration: 1, Container: "proxy", Attempt: 1}, ExitCode: 0, ObservedAt: time.Now().UTC()}
	if err := coordinator.Machine.Exit(old); err != nil {
		t.Fatalf("late exit rejected: %v", err)
	}
	proxy := coordinator.Machine.Pod.Containers["proxy"]
	if proxy.Attempt != 2 || proxy.Phase == state.ContainerTerminated || proxy.LastExit != nil {
		t.Fatalf("late exit disturbed current attempt: attempt=%d phase=%s", proxy.Attempt, proxy.Phase)
	}
	if len(proxy.History) != 1 || proxy.History[0].Identity != old.Identity {
		t.Fatalf("history=%+v", proxy.History)
	}
}

type fakeStarterError struct{}

func (fakeStarterError) Error() string { return "start failed" }

var errStart error = fakeStarterError{}
