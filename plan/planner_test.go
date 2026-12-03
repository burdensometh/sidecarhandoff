package plan

import (
	"math/rand"
	"strings"
	"testing"
	"time"
)

func plannerTestSpec() Spec {
	return testSpec()
}

func renderWaves(waves []Wave) string {
	var b strings.Builder
	for i, w := range waves {
		if i > 0 {
			b.WriteByte(';')
		}
		b.WriteString(strings.Join(w.Containers, ","))
	}
	return b.String()
}

func TestPlannerWavesMatchStatelessReference(t *testing.T) {
	spec := plannerTestSpec()
	p := NewPlanner(spec)
	got, err := p.Waves(spec)
	if err != nil {
		t.Fatal(err)
	}
	want, err := Waves(spec)
	if err != nil {
		t.Fatal(err)
	}
	if renderWaves(got) != renderWaves(want) {
		t.Fatalf("planner=%v reference=%v", got, want)
	}
	for i := range want {
		if got[i].Number != want[i].Number {
			t.Fatalf("wave number mismatch at %d: %d != %d", i, got[i].Number, want[i].Number)
		}
	}
}

func TestPlannerCacheHitIsStableAcrossQueries(t *testing.T) {
	spec := plannerTestSpec()
	p := NewPlanner(spec)
	first, _ := p.Waves(spec)
	second, _ := p.Waves(spec)
	if renderWaves(first) != renderWaves(second) {
		t.Fatalf("cached waves differ: %v vs %v", first, second)
	}
	// Caller must not be able to corrupt the cached plan.
	first[0].Containers[0] = "tampered"
	again, _ := p.Waves(spec)
	if again[0].Containers[0] == "tampered" {
		t.Fatal("returned waves alias the planner's cached slice")
	}
}

func TestPlannerAddEdgeOnlyTouchesAffectedRegion(t *testing.T) {
	spec := plannerTestSpec()
	p := NewPlanner(spec)

	// Add a new edge i1 -> logs: only logs can move, everything else stays.
	if err := p.AddEdge("i1", "logs"); err != nil {
		t.Fatal(err)
	}
	got, err := p.Waves(spec)
	if err != nil {
		t.Fatal(err)
	}

	updated := spec.Clone()
	updated.Generation = spec.Generation // same identity: incremental path
	for i := range updated.Containers {
		if updated.Containers[i].Name == "logs" {
			updated.Containers[i].DependsOn = append(updated.Containers[i].DependsOn, "i1")
		}
	}
	want, err := Waves(updated)
	if err != nil {
		t.Fatal(err)
	}
	if renderWaves(got) != renderWaves(want) {
		t.Fatalf("incremental=%v reference=%v", got, want)
	}
}

func TestPlannerRemoveEdge(t *testing.T) {
	spec := plannerTestSpec()
	p := NewPlanner(spec)
	if err := p.RemoveEdge("i2", "logs"); err != nil {
		t.Fatal(err)
	}
	got, err := p.Waves(spec)
	if err != nil {
		t.Fatal(err)
	}
	updated := spec.Clone()
	for i := range updated.Containers {
		if updated.Containers[i].Name == "logs" {
			updated.Containers[i].DependsOn = nil
		}
	}
	want, err := Waves(updated)
	if err != nil {
		t.Fatal(err)
	}
	if renderWaves(got) != renderWaves(want) {
		t.Fatalf("incremental=%v reference=%v", got, want)
	}
}

func TestPlannerReplaceDependencies(t *testing.T) {
	spec := plannerTestSpec()
	p := NewPlanner(spec)
	if err := p.ReplaceDependencies("app", []string{"proxy"}); err != nil {
		t.Fatal(err)
	}
	got, err := p.Waves(spec)
	if err != nil {
		t.Fatal(err)
	}
	updated := spec.Clone()
	for i := range updated.Containers {
		if updated.Containers[i].Name == "app" {
			updated.Containers[i].DependsOn = []string{"proxy"}
		}
	}
	want, err := Waves(updated)
	if err != nil {
		t.Fatal(err)
	}
	if renderWaves(got) != renderWaves(want) {
		t.Fatalf("incremental=%v reference=%v", got, want)
	}
}

func TestPlannerEdgeValidation(t *testing.T) {
	p := NewPlanner(plannerTestSpec())
	if err := p.AddEdge("i1", "ghost"); err == nil || err.Error() != "unknown container: ghost" {
		t.Fatalf("add edge to unknown node: %v", err)
	}
	if err := p.RemoveEdge("ghost", "i1"); err == nil || err.Error() != "unknown container: ghost" {
		t.Fatalf("remove edge from unknown node: %v", err)
	}
	if err := p.ReplaceDependencies("ghost", nil); err == nil || err.Error() != "unknown container: ghost" {
		t.Fatalf("replace deps of unknown node: %v", err)
	}
	if err := p.ReplaceDependencies("app", []string{"ghost"}); err == nil || err.Error() != "unknown container: ghost" {
		t.Fatalf("replace deps with unknown target: %v", err)
	}
	// Re-adding an existing edge and removing an absent edge are no-ops.
	if err := p.AddEdge("i1", "proxy"); err != nil {
		t.Fatal(err)
	}
	if err := p.RemoveEdge("i1", "app"); err != nil {
		t.Fatal(err)
	}
}

func TestPlannerCycleReportsAllRemainingNodes(t *testing.T) {
	spec := plannerTestSpec()
	p := NewPlanner(spec)
	if err := p.AddEdge("app", "i1"); err != nil {
		t.Fatal(err)
	}
	_, gotErr := p.Waves(spec)
	if gotErr == nil {
		t.Fatal("expected cycle error")
	}
	updated := spec.Clone()
	for i := range updated.Containers {
		if updated.Containers[i].Name == "i1" {
			updated.Containers[i].DependsOn = []string{"app"}
		}
	}
	_, wantErr := Waves(updated)
	if wantErr == nil {
		t.Fatal("reference did not detect cycle")
	}
	if gotErr.Error() != wantErr.Error() {
		t.Fatalf("cycle error mismatch:\n got %q\nwant %q", gotErr, wantErr)
	}
	// The error must enumerate every node still on a dependency edge.
	for _, name := range []string{"app", "i1", "i2", "logs", "proxy"} {
		if !strings.Contains(gotErr.Error(), name) {
			t.Fatalf("cycle error %q missing node %s", gotErr, name)
		}
	}
}

func TestPlannerFirstQueryAfterInvalidationIsCorrect(t *testing.T) {
	spec := plannerTestSpec()
	p := NewPlanner(spec)
	if err := p.AddEdge("app", "i1"); err != nil {
		t.Fatal(err)
	}
	// First query after invalidation must surface the cycle, not the old plan.
	if _, err := p.Waves(spec); err == nil {
		t.Fatal("stale plan returned after invalidation")
	}
	// Repairing the graph must recover a correct plan on the next query.
	if err := p.RemoveEdge("app", "i1"); err != nil {
		t.Fatal(err)
	}
	got, err := p.Waves(spec)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := Waves(spec)
	if renderWaves(got) != renderWaves(want) {
		t.Fatalf("repaired plan mismatch: %v vs %v", got, want)
	}
}

func TestPlannerConstructedOnCyclicSpecThenRepaired(t *testing.T) {
	// i1 -> app closes a cycle with the original i2 -> app -> ... chain.
	cyclic := plannerTestSpec()
	cyclic.Containers[0].DependsOn = []string{"app"}
	p := NewPlanner(cyclic)

	_, gotErr := p.Waves(cyclic)
	if gotErr == nil {
		t.Fatal("expected cycle error on cyclic construction spec")
	}
	_, wantErr := Waves(cyclic)
	if gotErr.Error() != wantErr.Error() {
		t.Fatalf("cycle text mismatch: %q vs %q", gotErr, wantErr)
	}
	for _, name := range []string{"app", "i1", "i2", "logs", "proxy"} {
		if !strings.Contains(gotErr.Error(), name) {
			t.Fatalf("cycle error %q missing node %s", gotErr, name)
		}
	}

	// Repair via a single edge change; there is no cached healthy plan, so the
	// first query after invalidation must still produce a correct result.
	if err := p.ReplaceDependencies("i1", nil); err != nil {
		t.Fatal(err)
	}
	healthy := cyclic.Clone()
	healthy.Containers[0].DependsOn = nil
	got, err := p.Waves(healthy)
	if err != nil {
		t.Fatalf("repaired planner still failing: %v", err)
	}
	want, _ := Waves(healthy)
	if renderWaves(got) != renderWaves(want) {
		t.Fatalf("repaired waves mismatch: %v vs %v", got, want)
	}
	// Subsequent incremental changes stay correct once healthy levels exist.
	if err := p.AddEdge("i1", "logs"); err != nil {
		t.Fatal(err)
	}
	healthy2 := healthy.Clone()
	for i := range healthy2.Containers {
		if healthy2.Containers[i].Name == "logs" {
			healthy2.Containers[i].DependsOn = append(healthy2.Containers[i].DependsOn, "i1")
		}
	}
	got, err = p.Waves(healthy2)
	if err != nil {
		t.Fatal(err)
	}
	want, _ = Waves(healthy2)
	if renderWaves(got) != renderWaves(want) {
		t.Fatalf("post-repair incremental mismatch: %v vs %v", got, want)
	}
}

func TestPlannerCacheIsolatedAcrossUIDAndGeneration(t *testing.T) {
	first := plannerTestSpec()
	p := NewPlanner(first)
	if _, err := p.Waves(first); err != nil {
		t.Fatal(err)
	}

	// Same graph, new UID: cache must be discarded and rebuilt.
	otherUID := first.Clone()
	otherUID.UID = "other-pod"
	otherUID.Containers[0].DependsOn = []string{"app"} // cycle
	waves, err := p.Waves(otherUID)
	if err == nil {
		t.Fatalf("UID change reused stale cache: %v", waves)
	}
	if p.UID() != "other-pod" {
		t.Fatalf("planner identity uid=%q", p.UID())
	}

	// Same UID, new generation with the same cyclic graph.
	nextGen := otherUID.Clone()
	nextGen.Generation = 2
	if _, err = p.Waves(nextGen); err == nil {
		t.Fatal("generation change reused stale cache")
	}
	if p.Generation() != 2 {
		t.Fatalf("planner identity generation=%d", p.Generation())
	}

	// Reverting to the original identity must rebuild the healthy plan.
	got, err := p.Waves(first)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := Waves(first)
	if renderWaves(got) != renderWaves(want) {
		t.Fatalf("identity revert mismatch: %v vs %v", got, want)
	}
}

func TestPlannerUpdateIncrementalAndFullRebuild(t *testing.T) {
	spec := plannerTestSpec()
	p := NewPlanner(spec)

	// Same identity, same nodes, edge-only delta -> incremental.
	updated := spec.Clone()
	updated.Containers[4].DependsOn = nil // logs loses its i2 dependency
	if err := p.Update(updated); err != nil {
		t.Fatal(err)
	}
	got, _ := p.Waves(updated)
	want, _ := Waves(updated)
	if renderWaves(got) != renderWaves(want) {
		t.Fatalf("incremental update mismatch: %v vs %v", got, want)
	}

	// A new node forces a full rebuild.
	withNode := updated.Clone()
	withNode.Containers = append(withNode.Containers, Container{
		Name: "watchdog", Role: RoleSidecar, Command: []string{"sleep", "1"}, DependsOn: []string{"proxy"},
	})
	if err := p.Update(withNode); err != nil {
		t.Fatal(err)
	}
	got, _ = p.Waves(withNode)
	want, _ = Waves(withNode)
	if renderWaves(got) != renderWaves(want) {
		t.Fatalf("full rebuild mismatch: %v vs %v", got, want)
	}

	// A removed node forces a full rebuild too.
	withoutNode := updated.Clone()
	withoutNode.Containers = withoutNode.Containers[:4]
	if err := p.Update(withoutNode); err != nil {
		t.Fatal(err)
	}
	got, _ = p.Waves(withoutNode)
	want, _ = Waves(withoutNode)
	if renderWaves(got) != renderWaves(want) {
		t.Fatalf("shrink rebuild mismatch: %v vs %v", got, want)
	}
}

func TestPlannerDependantsMatchStatelessReference(t *testing.T) {
	spec := plannerTestSpec()
	p := NewPlanner(spec)
	for _, c := range spec.Containers {
		got, err := p.Dependants(c.Name)
		if err != nil {
			t.Fatal(err)
		}
		want, err := Dependants(spec, c.Name)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("Dependants(%s)=%v want %v", c.Name, got, want)
		}
	}
	if _, err := p.Dependants("ghost"); err == nil {
		t.Fatal("expected unknown container error")
	}
}

// TestPlannerDifferentialRandomDAGs exercises every incremental edge change
// against an independent full-graph recomputation over many random DAGs.
func TestPlannerDifferentialRandomDAGs(t *testing.T) {
	rng := rand.New(rand.NewSource(20261203))
	for iter := 0; iter < 200; iter++ {
		n := 3 + rng.Intn(18)
		names := make([]string, n)
		for i := range names {
			names[i] = nodeName(i)
		}
		// Build a random DAG by only allowing edges from lower index to higher.
		deps := make([]map[string]bool, n)
		for i := range deps {
			deps[i] = map[string]bool{}
		}
		for i := 1; i < n; i++ {
			for j := 0; j < i; j++ {
				if rng.Float64() < 0.28 {
					deps[i][names[j]] = true
				}
			}
			if len(deps[i]) == 0 {
				// Keep it connected enough to produce interesting waves.
				deps[i][names[rng.Intn(i)]] = true
			}
		}
		spec := randomSpec("pod-diff", 1, names, deps)
		p := NewPlanner(spec)
		if _, err := p.Waves(spec); err != nil {
			t.Fatalf("iter %d: initial plan failed: %v", iter, err)
		}

		// Apply a random sequence of single-edge add/remove operations.
		for step := 0; step < 24; step++ {
			j := 1 + rng.Intn(n-1)
			k := rng.Intn(j)
			from, to := names[k], names[j] // always DAG-directional
			if deps[j][from] {
				if err := p.RemoveEdge(from, to); err != nil {
					t.Fatalf("iter %d step %d remove: %v", iter, step, err)
				}
				delete(deps[j], from)
			} else {
				if err := p.AddEdge(from, to); err != nil {
					t.Fatalf("iter %d step %d add: %v", iter, step, err)
				}
				deps[j][from] = true
			}
			current := randomSpec("pod-diff", 1, names, deps)
			got, gotErr := p.Waves(current)
			want, wantErr := Waves(current)
			if (gotErr == nil) != (wantErr == nil) {
				t.Fatalf("iter %d step %d error mismatch: got=%v want=%v", iter, step, gotErr, wantErr)
			}
			if gotErr != nil {
				if gotErr.Error() != wantErr.Error() {
					t.Fatalf("iter %d step %d cycle text mismatch:\n got %q\nwant %q", iter, step, gotErr, wantErr)
				}
				continue
			}
			if renderWaves(got) != renderWaves(want) {
				t.Fatalf("iter %d step %d waves mismatch:\n got %s\nwant %s", iter, step, renderWaves(got), renderWaves(want))
			}
		}

		// Reconciliation via Update on the final graph must match as well.
		final := randomSpec("pod-diff", 1, names, deps)
		if err := p.Update(final); err != nil {
			t.Fatalf("iter %d update: %v", iter, err)
		}
		got, _ := p.Waves(final)
		want, _ := Waves(final)
		if renderWaves(got) != renderWaves(want) {
			t.Fatalf("iter %d final update mismatch:\n got %s\nwant %s", iter, renderWaves(got), renderWaves(want))
		}
	}
}

// TestPlannerDifferentialRandomCycles makes sure cycles introduced and
// repaired one edge at a time always reproduce the reference error exactly.
func TestPlannerDifferentialRandomCycles(t *testing.T) {
	rng := rand.New(rand.NewSource(7711))
	for iter := 0; iter < 100; iter++ {
		n := 4 + rng.Intn(12)
		names := make([]string, n)
		for i := range names {
			names[i] = nodeName(i)
		}
		// A richly connected index-ordered DAG, so most lower-index nodes are
		// reachable from higher ones and a back edge genuinely closes a cycle.
		deps := make([]map[string]bool, n)
		for i := range deps {
			deps[i] = map[string]bool{}
		}
		for i := 1; i < n; i++ {
			deps[i][names[i-1]] = true // chain keeps every node reachable
			for j := 0; j < i-1; j++ {
				if rng.Float64() < 0.35 {
					deps[i][names[j]] = true
				}
			}
		}
		spec := randomSpec("pod-cycle", 1, names, deps)
		if _, err := Waves(spec); err != nil {
			t.Fatalf("iter %d: seed graph unexpectedly cyclic: %v", iter, err)
		}
		p := NewPlanner(spec)

		// Pick a new back edge hi -> lo where lo is reachable from hi, which
		// is exactly the condition that closes a cycle.
		var candidates [][2]int
		for hi := 1; hi < n; hi++ {
			reachable := reachableSet(names, deps, hi)
			for lo := 0; lo < hi; lo++ {
				if !deps[lo][names[hi]] && reachable[lo] {
					candidates = append(candidates, [2]int{hi, lo})
				}
			}
		}
		if len(candidates) == 0 {
			continue
		}
		pick := candidates[rng.Intn(len(candidates))]
		from, to := names[pick[0]], names[pick[1]]
		if err := p.AddEdge(from, to); err != nil {
			t.Fatal(err)
		}
		deps[pick[1]][from] = true
		cyclic := randomSpec("pod-cycle", 1, names, deps)
		got, gotErr := p.Waves(cyclic)
		_, wantErr := Waves(cyclic)
		if gotErr == nil || wantErr == nil {
			t.Fatalf("iter %d: cycle not detected (got=%v)", iter, got)
		}
		if gotErr.Error() != wantErr.Error() {
			t.Fatalf("iter %d: cycle text mismatch %q vs %q", iter, gotErr, wantErr)
		}

		if err := p.RemoveEdge(from, to); err != nil {
			t.Fatal(err)
		}
		delete(deps[pick[1]], from)
		repaired := randomSpec("pod-cycle", 1, names, deps)
		got, gotErr = p.Waves(repaired)
		want, wantErr := Waves(repaired)
		if gotErr != nil || wantErr != nil {
			t.Fatalf("iter %d: repaired graph still failing: %v vs %v", iter, gotErr, wantErr)
		}
		if renderWaves(got) != renderWaves(want) {
			t.Fatalf("iter %d: repaired waves mismatch %s vs %s", iter, renderWaves(got), renderWaves(want))
		}
	}
}

// reachableSet returns the node indices reachable from start following
// dependency edges (deps[j] lists providers of node j), i.e. the ancestors.
func reachableSet(names []string, deps []map[string]bool, start int) map[int]bool {
	seen := map[int]bool{}
	stack := []int{start}
	indexByName := map[string]int{}
	for i, name := range names {
		indexByName[name] = i
	}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		for provider := range deps[cur] {
			j := indexByName[provider]
			if !seen[j] {
				seen[j] = true
				stack = append(stack, j)
			}
		}
	}
	return seen
}

func TestPlannerBatchedChangesRecomputeOnce(t *testing.T) {
	spec := plannerTestSpec()
	p := NewPlanner(spec)
	// Several edge changes before any query: seeds union into one region pass.
	if err := p.AddEdge("i1", "logs"); err != nil {
		t.Fatal(err)
	}
	if err := p.RemoveEdge("i2", "logs"); err != nil {
		t.Fatal(err)
	}
	if err := p.AddEdge("proxy", "logs"); err != nil {
		t.Fatal(err)
	}
	got, err := p.Waves(spec)
	if err != nil {
		t.Fatal(err)
	}
	updated := spec.Clone()
	for i := range updated.Containers {
		if updated.Containers[i].Name == "logs" {
			updated.Containers[i].DependsOn = []string{"i1", "proxy"}
		}
	}
	want, _ := Waves(updated)
	if renderWaves(got) != renderWaves(want) {
		t.Fatalf("batched=%v reference=%v", got, want)
	}
}

func nodeName(i int) string {
	s := itoa(i)
	if len(s) < 3 {
		s = strings.Repeat("0", 3-len(s)) + s
	}
	return "n" + s
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b []byte
	for i > 0 {
		b = append([]byte{byte('0' + i%10)}, b...)
		i /= 10
	}
	return string(b)
}

func randomSpec(uid string, gen int64, names []string, deps []map[string]bool) Spec {
	containers := make([]Container, 0, len(names))
	for i, name := range names {
		var d []string
		for dep := range deps[i] {
			d = append(d, dep)
		}
		role := RoleSidecar
		if i == len(names)-1 {
			role = RoleApp
		}
		if i == 0 {
			role = RoleInit
		}
		containers = append(containers, Container{Name: name, Role: role, Command: []string{"true"}, DependsOn: d})
	}
	return Spec{UID: uid, Generation: gen, Name: "random", TerminationBudget: time.Second, Containers: containers}
}

func benchmarkSpec(n int) Spec {
	names := make([]string, n)
	for i := range names {
		names[i] = nodeName(i)
	}
	deps := make([]map[string]bool, n)
	for i := range deps {
		deps[i] = map[string]bool{}
	}
	for i := 1; i < n; i++ {
		deps[i][names[i-1]] = true
		if i >= 2 {
			deps[i][names[(i-1)/2]] = true
		}
	}
	return randomSpec("pod-bench", 1, names, deps)
}

// wideBenchmarkSpec builds a shallow graph: every non-root node depends on
// the root, plus a small side chain n1 -> n2. A change touching the side
// chain therefore affects only a constant-sized region.
func wideBenchmarkSpec(n int) Spec {
	names := make([]string, n)
	for i := range names {
		names[i] = nodeName(i)
	}
	deps := make([]map[string]bool, n)
	for i := range deps {
		deps[i] = map[string]bool{}
	}
	for i := 1; i < n; i++ {
		deps[i][names[0]] = true
	}
	deps[2][names[1]] = true
	return randomSpec("pod-wide", 1, names, deps)
}

func BenchmarkStatelessWaves(b *testing.B) {
	spec := benchmarkSpec(500)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := Waves(spec); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPlannerCacheHit(b *testing.B) {
	spec := benchmarkSpec(500)
	p := NewPlanner(spec)
	if _, err := p.Waves(spec); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := p.Waves(spec); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPlannerSingleEdgeChange(b *testing.B) {
	spec := benchmarkSpec(500)
	p := NewPlanner(spec)
	if _, err := p.Waves(spec); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		// Toggle an edge at the root so the affected region stays small.
		// nodeName(0) -> nodeName(3) is absent in benchmarkSpec (node 3's
		// providers are nodes 2 and 1), so the toggle is always effective.
		if err := p.AddEdge(nodeName(0), nodeName(3)); err != nil {
			b.Fatal(err)
		}
		if _, err := p.Waves(spec); err != nil {
			b.Fatal(err)
		}
		if err := p.RemoveEdge(nodeName(0), nodeName(3)); err != nil {
			b.Fatal(err)
		}
		if _, err := p.Waves(spec); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStatelessWavesWide(b *testing.B) {
	spec := wideBenchmarkSpec(500)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := Waves(spec); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPlannerSingleEdgeChangeWide(b *testing.B) {
	spec := wideBenchmarkSpec(500)
	p := NewPlanner(spec)
	if _, err := p.Waves(spec); err != nil {
		b.Fatal(err)
	}
	// nodeName(1) -> nodeName(3) is absent and node 3 has no followers, so
	// the affected region is exactly one node regardless of graph width.
	from, to := nodeName(1), nodeName(3)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := p.AddEdge(from, to); err != nil {
			b.Fatal(err)
		}
		if _, err := p.Waves(spec); err != nil {
			b.Fatal(err)
		}
		if err := p.RemoveEdge(from, to); err != nil {
			b.Fatal(err)
		}
		if _, err := p.Waves(spec); err != nil {
			b.Fatal(err)
		}
	}
}
