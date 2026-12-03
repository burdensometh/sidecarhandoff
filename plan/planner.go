package plan

import (
	"errors"
	"fmt"
	"sort"
	"sync"
)

// Planner memoizes the dependency-wave plan of one pod identity, identified
// by (UID, generation). A full build is O(V+E); after that, a repeated query
// for the unchanged spec is an O(1) cache hit, and a single edge change only
// re-levels the nodes reachable from the changed edge instead of rescanning
// the whole graph.
//
// Cache isolation rules:
//   - A planner never reuses a result across pod UIDs or generations: a
//     different identity forces a full rebuild.
//   - Every structural mutation marks the plan dirty; the first query after
//     invalidation recomputes before returning, so a stale wave can never
//     escape, including when the recomputation discovers a cycle.
//
// The emitted waves, wave numbers, in-wave name order and cycle error text
// are produced by the same kahnTopo core as the stateless Waves function.
type Planner struct {
	mu sync.Mutex

	uid        string
	generation int64

	// Graph state. An edge d -> c means container c depends on container d.
	nodes    map[string]bool
	preds    map[string]map[string]bool // c -> set of its dependency providers
	succ     map[string]map[string]bool // d -> set of its dependants
	indegree map[string]int

	// dirty means the graph changed since waves/err were last computed;
	// seeds holds the dependent-side nodes of every pending edge change.
	dirty bool
	seeds map[string]bool

	// Derived plan state, valid together with err whenever !dirty.
	levels map[string]int   // node -> wave number (= longest dependency depth)
	groups map[int][]string // wave number -> sorted member names
	waves  []Wave
	err    error
}

// NewPlanner builds a planner for spec, running the initial O(V+E) plan
// immediately. A cycle in spec is not fatal: the error is retained and
// reported again on every query until the graph is repaired.
func NewPlanner(spec Spec) *Planner {
	p := &Planner{}
	p.rebuildFromSpecLocked(spec)
	return p
}

// UID and Generation report the identity whose plan is currently cached.
func (p *Planner) UID() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.uid
}

func (p *Planner) Generation() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.generation
}

// Waves returns the planned waves for spec. When spec carries the same
// (UID, generation) as the cached identity and no edge change is pending,
// the cached plan is returned in O(1). An identity change or an applied
// mutation triggers the minimum necessary recomputation before return.
//
// Mutations must be applied through AddEdge, RemoveEdge,
// ReplaceDependencies or Update; editing a spec's containers in place and
// passing it here with the same identity is not a supported mutation path.
func (p *Planner) Waves(spec Spec) ([]Wave, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if spec.UID != p.uid || spec.Generation != p.generation {
		// Cache must never cross a UID or generation boundary.
		p.rebuildFromSpecLocked(spec)
	} else if p.dirty {
		p.recomputeLocked()
	}
	return cloneWaves(p.waves), p.err
}

// AddEdge records that container to depends on container from. An edge that
// already exists is a no-op. Unknown containers return an error; a cycle
// introduced by the edge is reported from the next Waves/Update call.
func (p *Planner) AddEdge(from, to string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.nodes[from] {
		return fmt.Errorf("unknown container: %s", from)
	}
	if !p.nodes[to] {
		return fmt.Errorf("unknown container: %s", to)
	}
	if p.succ[from][to] {
		return nil
	}
	p.succ[from][to] = true
	p.preds[to][from] = true
	p.indegree[to]++
	p.markDirtyLocked(to)
	return nil
}

// RemoveEdge drops the dependency of container to on container from. An edge
// that does not exist is a no-op.
func (p *Planner) RemoveEdge(from, to string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.nodes[from] {
		return fmt.Errorf("unknown container: %s", from)
	}
	if !p.nodes[to] {
		return fmt.Errorf("unknown container: %s", to)
	}
	if !p.succ[from][to] {
		return nil
	}
	delete(p.succ[from], to)
	delete(p.preds[to], from)
	p.indegree[to]--
	p.markDirtyLocked(to)
	return nil
}

// ReplaceDependencies rewrites the full dependency set of container in one
// invalidation region, regardless of how many edges differ. The resulting
// plan, queried afterwards, is identical to rebuilding from an equivalent
// spec.
func (p *Planner) ReplaceDependencies(container string, deps []string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.nodes[container] {
		return fmt.Errorf("unknown container: %s", container)
	}
	next := make(map[string]bool, len(deps))
	for _, d := range deps {
		if !p.nodes[d] {
			return fmt.Errorf("unknown container: %s", d)
		}
		next[d] = true
	}
	for d := range p.preds[container] {
		if !next[d] {
			delete(p.succ[d], container)
			delete(p.preds[container], d)
			p.indegree[container]--
			p.markDirtyLocked(container)
		}
	}
	for d := range next {
		if !p.preds[container][d] {
			p.succ[d][container] = true
			p.preds[container][d] = true
			p.indegree[container]++
			p.markDirtyLocked(container)
		}
	}
	return nil
}

// Update reconciles the planner with spec and returns the planning error
// (nil for an acyclic graph). With the same identity and node set, only the
// differing dependency edges are applied and the affected region is
// re-leveled; a new identity or a changed container set forces a full
// O(V+E) rebuild.
func (p *Planner) Update(spec Spec) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if spec.UID != p.uid || spec.Generation != p.generation || !p.sameNodeSetLocked(spec) {
		return p.rebuildFromSpecLocked(spec)
	}
	for _, c := range spec.Containers {
		next := make(map[string]bool, len(c.DependsOn))
		for _, d := range c.DependsOn {
			next[d] = true
		}
		for d := range p.preds[c.Name] {
			if !next[d] {
				delete(p.succ[d], c.Name)
				delete(p.preds[c.Name], d)
				p.indegree[c.Name]--
				p.markDirtyLocked(c.Name)
			}
		}
		for d := range next {
			if !p.preds[c.Name][d] {
				p.succ[d][c.Name] = true
				p.preds[c.Name][d] = true
				p.indegree[c.Name]++
				p.markDirtyLocked(c.Name)
			}
		}
	}
	if p.dirty {
		p.recomputeLocked()
	}
	return p.err
}

// Dependants returns the transitive dependants of name in name-sorted order,
// matching the stateless Dependants function while reusing the maintained
// follower adjacency in O(V+E).
func (p *Planner) Dependants(name string) ([]string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.nodes[name] {
		return nil, errors.New("unknown container: " + name)
	}
	seen := make(map[string]bool, len(p.nodes))
	var queue []string
	for d := range p.succ[name] {
		queue = append(queue, d)
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if seen[cur] {
			continue
		}
		seen[cur] = true
		for d := range p.succ[cur] {
			queue = append(queue, d)
		}
	}
	out := make([]string, 0, len(seen))
	for n := range seen {
		out = append(out, n)
	}
	sort.Strings(out)
	return out, nil
}

func (p *Planner) markDirtyLocked(seed string) {
	p.dirty = true
	if p.seeds == nil {
		p.seeds = map[string]bool{}
	}
	p.seeds[seed] = true
}

func (p *Planner) sameNodeSetLocked(spec Spec) bool {
	if len(spec.Containers) != len(p.nodes) {
		return false
	}
	for _, c := range spec.Containers {
		if !p.nodes[c.Name] {
			return false
		}
	}
	return true
}

// rebuildFromSpecLocked replaces identity, graph and plan from spec wholesale.
func (p *Planner) rebuildFromSpecLocked(spec Spec) error {
	p.uid = spec.UID
	p.generation = spec.Generation

	nodes := make(map[string]bool, len(spec.Containers))
	preds := make(map[string]map[string]bool, len(spec.Containers))
	succ := make(map[string]map[string]bool, len(spec.Containers))
	indegree := make(map[string]int, len(spec.Containers))
	for _, c := range spec.Containers {
		nodes[c.Name] = true
		preds[c.Name] = map[string]bool{}
		succ[c.Name] = map[string]bool{}
		indegree[c.Name] = len(c.DependsOn)
	}
	for _, c := range spec.Containers {
		for _, d := range c.DependsOn {
			if succ[d] == nil {
				succ[d] = map[string]bool{}
			}
			succ[d][c.Name] = true
			preds[c.Name][d] = true
		}
	}
	p.nodes = nodes
	p.preds = preds
	p.succ = succ
	p.indegree = indegree
	p.seeds = nil
	p.dirty = false
	return p.rebuildFromGraphLocked()
}

// rebuildFromGraphLocked reruns the shared topological core over the current
// graph. On success every derived structure is refreshed and the dirty flag
// is cleared; on a cycle the shared cycleError lists every node that still
// has an unsatisfied dependency and the pending invalidation is retained so
// a later repair is recomputed correctly.
func (p *Planner) rebuildFromGraphLocked() error {
	followers := make(map[string][]string, len(p.succ))
	for from, tos := range p.succ {
		for to := range tos {
			followers[from] = append(followers[from], to)
		}
	}
	indeg := make(map[string]int, len(p.indegree))
	for name, n := range p.indegree {
		indeg[name] = n
	}
	waves, err := kahnTopo(indeg, followers)
	if err != nil {
		// Clear every derived structure: stale levels from a previous healthy
		// graph must never feed a later incremental pass over this graph.
		p.levels = nil
		p.groups = nil
		p.waves = nil
		p.err = err
		return err
	}
	levels := make(map[string]int, len(p.nodes))
	groups := map[int][]string{}
	maxLevel := 0
	for _, w := range waves {
		if w.Number > maxLevel {
			maxLevel = w.Number
		}
		members := append([]string(nil), w.Containers...)
		groups[w.Number] = members
		for _, name := range members {
			levels[name] = w.Number
		}
	}
	p.levels = levels
	p.groups = groups
	p.waves = waves
	p.err = nil
	p.dirty = false
	p.seeds = nil
	return nil
}

// recomputeLocked applies pending edge changes with local scope. Only the
// seed nodes (dependent sides of changed edges) and their follower-reachable
// descendants can change level; every node outside that region provably keeps
// its level, so the restricted topological pass visits O(V'+E') of the
// affected region instead of all V+E.
func (p *Planner) recomputeLocked() {
	if !p.dirty {
		return
	}
	if len(p.seeds) == 0 {
		p.dirty = false
		return
	}
	// Incremental re-leveling requires valid prior levels for every node
	// outside the affected region. A planner that last saw a cycle (including
	// a cyclic spec passed to NewPlanner) has none, so repair the first time
	// with the shared full-graph core instead of reading nil/stale levels.
	if p.levels == nil || p.groups == nil {
		p.rebuildFromGraphLocked()
		return
	}

	region := make(map[string]bool, len(p.seeds))
	var stack []string
	for seed := range p.seeds {
		region[seed] = true
		stack = append(stack, seed)
	}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		for next := range p.succ[cur] {
			if !region[next] {
				region[next] = true
				stack = append(stack, next)
			}
		}
	}

	// Restricted Kahn: count only predecessors that belong to the region.
	regionIndegree := make(map[string]int, len(region))
	var queue []string
	for n := range region {
		for d := range p.preds[n] {
			if region[d] {
				regionIndegree[n]++
			}
		}
		if regionIndegree[n] == 0 {
			queue = append(queue, n)
		}
	}
	processed := make(map[string]bool, len(region))
	newLevels := make(map[string]int, len(region))
	for len(queue) > 0 {
		sort.Strings(queue)
		cur := queue[0]
		queue = queue[1:]
		if processed[cur] {
			continue
		}
		level := 0
		for d := range p.preds[cur] {
			depLevel := p.levels[d]
			if region[d] {
				depLevel = newLevels[d]
			}
			if depLevel+1 > level {
				level = depLevel + 1
			}
		}
		newLevels[cur] = level
		processed[cur] = true
		for next := range p.succ[cur] {
			if !region[next] {
				continue
			}
			regionIndegree[next]--
			if regionIndegree[next] == 0 {
				queue = append(queue, next)
			}
		}
	}

	if len(processed) != len(region) {
		// The change closed a cycle. Defer to the shared full-graph core so
		// the error enumerates all remaining nodes with the exact reference
		// wording; the dirty state stays on until the graph is repaired.
		p.rebuildFromGraphLocked()
		return
	}

	touched := map[int]bool{}
	for n := range region {
		oldLevel := p.levels[n]
		newLevel := newLevels[n]
		if oldLevel == newLevel {
			continue
		}
		members := p.groups[oldLevel]
		for i, member := range members {
			if member == n {
				p.groups[oldLevel] = append(members[:i], members[i+1:]...)
				break
			}
		}
		p.groups[newLevel] = append(p.groups[newLevel], n)
		touched[oldLevel] = true
		touched[newLevel] = true
		p.levels[n] = newLevel
	}
	for level := range touched {
		sort.Strings(p.groups[level])
	}

	maxLevel := 0
	for level := range p.groups {
		if len(p.groups[level]) > 0 && level > maxLevel {
			maxLevel = level
		}
	}
	waves := make([]Wave, 0, maxLevel+1)
	for level := 0; level <= maxLevel; level++ {
		members := p.groups[level]
		if len(members) == 0 {
			// DAG levels are dense; an empty interior level would indicate a
			// bookkeeping defect, so fall back to a full rebuild rather than
			// emit a plan that differs from the reference.
			p.rebuildFromGraphLocked()
			return
		}
		waves = append(waves, Wave{Number: level, Containers: append([]string(nil), members...)})
	}
	p.waves = waves
	p.err = nil
	p.dirty = false
	p.seeds = nil
}

func cloneWaves(in []Wave) []Wave {
	if in == nil {
		return nil
	}
	out := make([]Wave, len(in))
	for i := range in {
		out[i] = Wave{Number: in[i].Number, Containers: append([]string(nil), in[i].Containers...)}
	}
	return out
}
