package runtime

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"sidecarhandoff/plan"
	"sidecarhandoff/probe"
	"sidecarhandoff/records"
	"sidecarhandoff/state"
)

func prepSpec(cachePath string, ttl time.Duration) plan.Spec {
	return plan.Spec{
		UID: "p", Generation: 1, Name: "n", TerminationBudget: 40 * time.Millisecond,
		Containers: []plan.Container{
			{Name: "prepare", Role: plan.RoleInit, Command: []string{"true"}},
			{Name: "app", Role: plan.RoleApp, Command: []string{"app"}, Preparation: &plan.Preparation{
				Cache: &plan.CacheScheme{Path: cachePath},
				Init:  "prepare",
				TTL:   ttl,
			}},
		},
	}
}

func writeCache(t *testing.T, path string, rec CacheRecord) {
	t.Helper()
	b, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func newRun(t *testing.T, dir string, spec plan.Spec, clock *probe.FakeClock) (*records.Run, *Coordinator, *SimStarter) {
	t.Helper()
	run, err := records.CreateRun(dir, spec, clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	sim := &SimStarter{Now: clock.Now}
	c, err := NewCoordinator(run, sim, nil, clock)
	if err != nil {
		t.Fatal(err)
	}
	return run, c, sim
}

func reopen(t *testing.T, dir string, clock *probe.FakeClock) (*records.Run, *Coordinator, *SimStarter) {
	t.Helper()
	run, err := records.OpenRun(dir)
	if err != nil {
		t.Fatal(err)
	}
	sim := &SimStarter{}
	c, err := NewCoordinator(run, sim, nil, clock)
	if err != nil {
		t.Fatal(err)
	}
	return run, c, sim
}

func simProc(sim *SimStarter, key string) *SimProcess {
	sim.mu.Lock()
	defer sim.mu.Unlock()
	return sim.Processes[key]
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func containerPhase(c *Coordinator, name string) state.ContainerPhase {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Machine.Pod.Containers[name].Phase
}

func containerAttempt(c *Coordinator, name string) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Machine.Pod.Containers[name].Attempt
}

func podPhase(c *Coordinator) state.PodPhase {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Machine.Pod.Phase
}

func podFailure(c *Coordinator) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Machine.Pod.Failure
}

func TestCacheQualifiesBeforeInitRuns(t *testing.T) {
	clock := probe.NewFakeClock(time.Now().UTC())
	dir := t.TempDir()
	cache := filepath.Join(dir, "cache", "prepare.json")
	writeCache(t, cache, CacheRecord{UID: "p", Generation: 1})
	run, c, _ := newRun(t, filepath.Join(dir, "run"), prepSpec(cache, time.Minute), clock)
	defer run.Close()
	started, err := c.StartEligible(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(started) != 2 || started[0] != "app" || started[1] != "prepare" {
		t.Fatalf("started=%v", started)
	}
	if containerAttempt(c, "app") != 1 {
		t.Fatal("cache qualification did not release the consumer")
	}
}

func TestInitQualifiesWhenCacheMisses(t *testing.T) {
	clock := probe.NewFakeClock(time.Now().UTC())
	dir := t.TempDir()
	cache := filepath.Join(dir, "cache", "prepare.json")
	run, c, sim := newRun(t, filepath.Join(dir, "run"), prepSpec(cache, time.Minute), clock)
	defer run.Close()
	started, err := c.StartEligible(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(started) != 1 || started[0] != "prepare" {
		t.Fatalf("consumer started before any qualification: %v", started)
	}
	if containerPhase(c, "app") != state.ContainerWaiting {
		t.Fatalf("app phase=%s", containerPhase(c, "app"))
	}
	simProc(sim, "p/1/prepare/1").Finish(0)
	waitFor(t, "app start after init qualification", func() bool {
		return containerAttempt(c, "app") == 1
	})
}

func TestBothSchemesFailReportsAllReasons(t *testing.T) {
	clock := probe.NewFakeClock(time.Now().UTC())
	dir := t.TempDir()
	cache := filepath.Join(dir, "cache", "prepare.json")
	run, c, sim := newRun(t, filepath.Join(dir, "run"), prepSpec(cache, time.Minute), clock)
	defer run.Close()
	if _, err := c.StartEligible(context.Background()); err != nil {
		t.Fatal(err)
	}
	simProc(sim, "p/1/prepare/1").Finish(1)
	waitFor(t, "pod failure", func() bool { return podPhase(c) == state.PodFailed })
	failure := podFailure(c)
	for _, want := range []string{"app", "cache:", "init:", "exited 1"} {
		if !strings.Contains(failure, want) {
			t.Fatalf("failure %q missing %q", failure, want)
		}
	}
	if containerAttempt(c, "app") != 0 {
		t.Fatal("consumer started despite both schemes failing")
	}
}

func TestStaleCacheRecordDoesNotQualify(t *testing.T) {
	clock := probe.NewFakeClock(time.Now().UTC())
	dir := t.TempDir()
	cache := filepath.Join(dir, "cache", "prepare.json")
	writeCache(t, cache, CacheRecord{UID: "p", Generation: 9})
	run, c, sim := newRun(t, filepath.Join(dir, "run"), prepSpec(cache, time.Minute), clock)
	defer run.Close()
	started, err := c.StartEligible(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(started) != 1 || started[0] != "prepare" {
		t.Fatalf("stale cache released the consumer: %v", started)
	}
	simProc(sim, "p/1/prepare/1").Finish(1)
	waitFor(t, "pod failure", func() bool { return podPhase(c) == state.PodFailed })
	if !strings.Contains(podFailure(c), "belongs to run p/9") {
		t.Fatalf("failure %q does not report the stale record", podFailure(c))
	}
	if containerAttempt(c, "app") != 0 {
		t.Fatal("stale cache record filled the vacancy")
	}
}

func TestStaleCacheIgnoredWhenInitQualifies(t *testing.T) {
	clock := probe.NewFakeClock(time.Now().UTC())
	dir := t.TempDir()
	cache := filepath.Join(dir, "cache", "prepare.json")
	writeCache(t, cache, CacheRecord{UID: "p", Generation: 9})
	run, c, sim := newRun(t, filepath.Join(dir, "run"), prepSpec(cache, time.Minute), clock)
	defer run.Close()
	if _, err := c.StartEligible(context.Background()); err != nil {
		t.Fatal(err)
	}
	simProc(sim, "p/1/prepare/1").Finish(0)
	waitFor(t, "app start via init scheme", func() bool {
		return containerAttempt(c, "app") == 1
	})
}

func TestLateCacheDoesNotFillVacancy(t *testing.T) {
	clock := probe.NewFakeClock(time.Now().UTC())
	dir := t.TempDir()
	cache := filepath.Join(dir, "cache", "prepare.json")
	run, c, sim := newRun(t, filepath.Join(dir, "run"), prepSpec(cache, time.Minute), clock)
	defer run.Close()
	if _, err := c.StartEligible(context.Background()); err != nil {
		t.Fatal(err)
	}
	simProc(sim, "p/1/prepare/1").Finish(1)
	waitFor(t, "pod failure", func() bool { return podPhase(c) == state.PodFailed })
	// A valid record arriving after the gate latched must not reopen it.
	writeCache(t, cache, CacheRecord{UID: "p", Generation: 1})
	started, err := c.StartEligible(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(started) != 0 {
		t.Fatalf("late cache released %v", started)
	}
	if containerAttempt(c, "app") != 0 {
		t.Fatal("late cache filled the vacancy")
	}
}

func TestConsumerRunsWhileOneSchemeValid(t *testing.T) {
	clock := probe.NewFakeClock(time.Now().UTC())
	dir := t.TempDir()
	cache := filepath.Join(dir, "cache", "prepare.json")
	writeCache(t, cache, CacheRecord{UID: "p", Generation: 1})
	run, c, sim := newRun(t, filepath.Join(dir, "run"), prepSpec(cache, time.Minute), clock)
	defer run.Close()
	if _, err := c.StartEligible(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "app ready", func() bool { return containerPhase(c, "app") == state.ContainerReady })
	// The init scheme fails after the consumer started; the cache stays valid.
	simProc(sim, "p/1/prepare/1").Finish(1)
	if _, err := c.StartEligible(context.Background()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if phase := podPhase(c); phase != state.PodRunning {
		t.Fatalf("pod phase=%s after one scheme failed", phase)
	}
	if containerPhase(c, "app") != state.ContainerReady {
		t.Fatalf("app phase=%s", containerPhase(c, "app"))
	}
}

func TestBothSchemesLapseConvergesWithinBudget(t *testing.T) {
	base := time.Now().UTC()
	clock := probe.NewFakeClock(base)
	dir := t.TempDir()
	cache := filepath.Join(dir, "cache", "prepare.json")
	writeCache(t, cache, CacheRecord{UID: "p", Generation: 1, ValidUntil: base.Add(30 * time.Millisecond)})
	run, c, sim := newRun(t, filepath.Join(dir, "run"), prepSpec(cache, 30*time.Millisecond), clock)
	defer run.Close()
	if _, err := c.StartEligible(context.Background()); err != nil {
		t.Fatal(err)
	}
	simProc(sim, "p/1/prepare/1").Finish(0)
	waitFor(t, "init exit committed", func() bool { return containerPhase(c, "prepare") == state.ContainerTerminated })
	// Both qualifications lapse while the consumer runs.
	clock.Advance(60 * time.Millisecond)
	if _, err := c.StartEligible(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "pod convergence", func() bool { return podPhase(c) == state.PodFailed })
	failure := podFailure(c)
	for _, want := range []string{"cache:", "init:", "expired"} {
		if !strings.Contains(failure, want) {
			t.Fatalf("failure %q missing %q", failure, want)
		}
	}
	if containerPhase(c, "app") != state.ContainerTerminated {
		t.Fatalf("app phase=%s", containerPhase(c, "app"))
	}
	c.mu.Lock()
	deadline := c.Machine.Pod.TerminationDeadline
	c.mu.Unlock()
	if !deadline.Equal(base.Add(100 * time.Millisecond)) {
		t.Fatalf("deadline=%s, want converge time plus existing budget (%s)", deadline, base.Add(100*time.Millisecond))
	}
}

func TestReopenDoesNotReleaseExpiredQualification(t *testing.T) {
	base := time.Now().UTC()
	clock := probe.NewFakeClock(base)
	dir := t.TempDir()
	cache := filepath.Join(dir, "cache", "prepare.json")
	runDir := filepath.Join(dir, "run")
	writeCache(t, cache, CacheRecord{UID: "p", Generation: 1, ValidUntil: base.Add(30 * time.Millisecond)})
	run, c, sim := newRun(t, runDir, prepSpec(cache, 30*time.Millisecond), clock)
	if _, err := c.StartEligible(context.Background()); err != nil {
		t.Fatal(err)
	}
	simProc(sim, "p/1/prepare/1").Finish(0)
	waitFor(t, "init exit committed", func() bool { return containerPhase(c, "prepare") == state.ContainerTerminated })
	run.Close()
	// The coordinator reopens after both qualifications lapsed.
	clock.Advance(60 * time.Millisecond)
	run2, c2, _ := reopen(t, runDir, clock)
	defer run2.Close()
	if _, err := c2.Recover(context.Background()); err != nil {
		t.Logf("recover: %v", err)
	}
	waitFor(t, "pod failure", func() bool { return podPhase(c2) == state.PodFailed })
	if containerAttempt(c2, "app") != 1 {
		t.Fatalf("reopen released the consumer again: attempt=%d", containerAttempt(c2, "app"))
	}
}

func TestReopenWithValidQualificationRestartsConsumer(t *testing.T) {
	base := time.Now().UTC()
	clock := probe.NewFakeClock(base)
	dir := t.TempDir()
	cache := filepath.Join(dir, "cache", "prepare.json")
	runDir := filepath.Join(dir, "run")
	writeCache(t, cache, CacheRecord{UID: "p", Generation: 1, ValidUntil: base.Add(time.Hour)})
	run, c, sim := newRun(t, runDir, prepSpec(cache, time.Hour), clock)
	if _, err := c.StartEligible(context.Background()); err != nil {
		t.Fatal(err)
	}
	simProc(sim, "p/1/prepare/1").Finish(0)
	waitFor(t, "init exit committed", func() bool { return containerPhase(c, "prepare") == state.ContainerTerminated })
	run.Close()
	clock.Advance(10 * time.Millisecond)
	run2, c2, _ := reopen(t, runDir, clock)
	defer run2.Close()
	if _, err := c2.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "consumer restart", func() bool { return containerAttempt(c2, "app") == 2 })
}

func TestReopenAfterFailureStaysClosed(t *testing.T) {
	clock := probe.NewFakeClock(time.Now().UTC())
	dir := t.TempDir()
	cache := filepath.Join(dir, "cache", "prepare.json")
	runDir := filepath.Join(dir, "run")
	run, c, sim := newRun(t, runDir, prepSpec(cache, time.Minute), clock)
	if _, err := c.StartEligible(context.Background()); err != nil {
		t.Fatal(err)
	}
	simProc(sim, "p/1/prepare/1").Finish(1)
	waitFor(t, "pod failure", func() bool { return podPhase(c) == state.PodFailed })
	run.Close()
	run2, c2, _ := reopen(t, runDir, clock)
	defer run2.Close()
	started, err := c2.Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(started) != 0 {
		t.Fatalf("reopen released %v after the gate failed", started)
	}
	if containerAttempt(c2, "app") != 0 || containerAttempt(c2, "prepare") != 1 {
		t.Fatalf("attempts app=%d prepare=%d", containerAttempt(c2, "app"), containerAttempt(c2, "prepare"))
	}
}

func TestEvaluatePreparationCollectsAllReasons(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	spec := prepSpec("cache/prepare.json", time.Minute)
	pod, err := state.NewPod(spec, now)
	if err != nil {
		t.Fatal(err)
	}
	m := state.Machine{Pod: pod, Now: func() time.Time { return now }}
	e, _ := state.NewEvent(now, state.EventPodCreated, nil)
	if err := m.Commit(e); err != nil {
		t.Fatal(err)
	}
	id, err := m.Start("prepare", 10)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Exit(state.ExitReceipt{Identity: id, ExitCode: 2, ObservedAt: now}); err != nil {
		t.Fatal(err)
	}
	loader := func(string) ([]byte, error) {
		return json.Marshal(CacheRecord{UID: "other", Generation: 3})
	}
	report := EvaluatePreparation(m.Pod, spec.Containers[1], loader, now)
	if report.Open || !report.Hopeless {
		t.Fatalf("report=%+v", report)
	}
	reasons := report.Reasons()
	if len(reasons) != 2 {
		t.Fatalf("reasons=%v", reasons)
	}
	if !strings.HasPrefix(reasons[0], "cache:") || !strings.HasPrefix(reasons[1], "init:") {
		t.Fatalf("reasons=%v", reasons)
	}
	if !strings.Contains(reasons[0], "other/3") || !strings.Contains(reasons[1], "exited 2") {
		t.Fatalf("reasons=%v", reasons)
	}
}
