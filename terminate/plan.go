package terminate

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"sidecarhandoff/plan"
	"sidecarhandoff/state"
)

// Stop is one ordered shutdown action for a single container attempt.
//
// Every stop shares the pod's single absolute Deadline as its HardDeadline: the
// deadline is written once (the termination-deadline event is immutable and
// replayed on reopen), so a reopened coordinator never gets a fresh budget.
// SoftDeadline is the per-stop graceful-expiry point: the runner sends the
// stop signal first and only escalates to SIGKILL once SoftDeadline passes.
type Stop struct {
	Container    string         `json:"container"`
	Identity     state.Identity `json:"identity"`
	Wave         int            `json:"wave"`
	SoftDeadline time.Time      `json:"soft_deadline"`
	HardDeadline time.Time      `json:"hard_deadline"`
	Weight       int            `json:"weight"`
	// Signal is the effective stop signal sent for this stop (the container's
	// stop_signal or the runner default). It is recorded with the stop request
	// so the ledger and audit can prove which signal was used.
	Signal string `json:"signal,omitempty"`
}

type ShutdownPlan struct {
	PodUID     string    `json:"pod_uid"`
	Generation int64     `json:"generation"`
	StartedAt  time.Time `json:"started_at"`
	Deadline   time.Time `json:"deadline"`
	Stops      []Stop    `json:"stops"`
}

// Build constructs the ordered shutdown plan for the containers that are still
// live in pod at now.
//
// Ordering rules, in priority order:
//
//  1. Dependency safety (reverse dependency): if A depends on B and both are
//     stopped, A (the dependant) is signaled in an earlier wave than B (the
//     provider). A wave barrier waits for every stop in a wave to finish
//     before the next wave signals anything.
//  2. Role handoff: among containers that are already releaseable under rule 1,
//     alive apps go first, then unused ordinary sidecars (role "sidecar"),
//     then native sidecars (role "native-sidecar"). An ordinary sidecar that
//     is still required by a not-yet-stopped dependant is not "unused": the
//     dependency rule keeps it in the later wave.
//
// The absolute deadline is taken from the persisted pod state when present
// (the first write wins and is immutable); otherwise it is now + the spec
// budget. It is assigned as the shared HardDeadline of every stop. The budget
// remaining at now is split across the ordered waves by stop weight to place
// each wave's soft-expiry point; later waves and reopeners automatically see
// less remaining time.
func Build(spec plan.Spec, pod *state.PodState, now time.Time) (ShutdownPlan, error) {
	if pod == nil {
		return ShutdownPlan{}, errors.New("nil pod state")
	}
	if spec.UID != pod.UID || spec.Generation != pod.Generation {
		return ShutdownPlan{}, errors.New("spec and state identity differ")
	}
	if err := plan.Validate(spec); err != nil {
		return ShutdownPlan{}, err
	}
	deadline := pod.TerminationDeadline
	if deadline.IsZero() {
		deadline = now.Add(spec.TerminationBudget)
	}
	if deadline.Before(now) {
		// The shared absolute cutoff has already passed (e.g. a reopen long
		// after the first deadline write). Do not extend it.
		deadline = now
	}
	idx := spec.Index()

	type candidate struct {
		name   string
		weight int
	}
	var candidates []candidate
	for _, c := range spec.Containers {
		s := pod.Containers[c.Name]
		if c.Role.LongRunning() && s != nil && s.Attempt > 0 && s.Phase != state.ContainerTerminated {
			w := c.StopWeight
			if w <= 0 {
				w = 1
			}
			candidates = append(candidates, candidate{name: c.Name, weight: w})
		}
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].name < candidates[j].name })

	result := ShutdownPlan{PodUID: pod.UID, Generation: pod.Generation, StartedAt: now, Deadline: deadline}
	if len(candidates) == 0 {
		return result, nil
	}
	inSet := make(map[string]bool, len(candidates))
	weightByName := make(map[string]int, len(candidates))
	totalWeight := 0
	for _, c := range candidates {
		inSet[c.name] = true
		weightByName[c.name] = c.weight
		totalWeight += c.weight
	}

	waves := orderStopWaves(spec, idx, inSet)

	remaining := deadline.Sub(now)
	// Reserve a tail of the shared budget for SIGKILL delivery and the real
	// exit receipt after the soft point. Every stop's soft deadline is kept
	// at or before deadline-reap so the runner never races its own hard timer.
	reap := remaining / 8
	softCeiling := deadline.Add(-reap)
	cursor := now
	for wi, names := range waves {
		waveWeight := 0
		for _, name := range names {
			waveWeight += weightByName[name]
		}
		slice := time.Duration(0)
		if remaining > 0 && totalWeight > 0 {
			slice = time.Duration(int64(remaining) * int64(waveWeight) / int64(totalWeight))
			if slice <= 0 {
				slice = time.Nanosecond
			}
		}
		waveEnd := cursor.Add(slice)
		if waveEnd.After(deadline) || slice == 0 {
			waveEnd = deadline
		}
		// The weighted wave window is the graceful period for the stops in
		// this wave; never let the soft point consume the kill-reap tail of
		// the shared absolute deadline.
		soft := waveEnd
		if soft.After(softCeiling) {
			soft = softCeiling
		}
		for _, name := range names {
			c := idx[name]
			id, err := pod.CurrentIdentity(name)
			if err != nil {
				return ShutdownPlan{}, err
			}
			signal := c.StopSignal
			if signal == "" {
				signal = "TERM"
			}
			result.Stops = append(result.Stops, Stop{
				Container:    name,
				Identity:     id,
				Wave:         wi,
				SoftDeadline: soft,
				HardDeadline: deadline,
				Weight:       stopWeight(c),
				Signal:       signal,
			})
		}
		cursor = waveEnd
	}
	return result, nil
}

func stopWeight(c plan.Container) int {
	if c.StopWeight > 0 {
		return c.StopWeight
	}
	return 1
}

// orderStopWaves returns the execution waves for the candidate stop set.
//
// A dependency edge dependant -> provider imposes wave(dependant) <
// wave(provider). Waves are emitted with role priority among the nodes that
// are currently releaseable: RoleApp first, then RoleSidecar (ordinary
// sidecars), then RoleNativeSidecar. A node whose provider/dependant chain is
// not yet released waits, which is exactly what keeps a container still used
// by a live dependant from receiving an early signal.
func orderStopWaves(spec plan.Spec, idx map[string]plan.Container, candidates map[string]bool) [][]string {
	// earlier[provider] = set of dependants that must be assigned an earlier
	// wave before the provider may be released.
	earlier := make(map[string]map[string]bool, len(candidates))
	for name := range candidates {
		for _, dep := range idx[name].DependsOn {
			if candidates[dep] {
				if earlier[dep] == nil {
					earlier[dep] = map[string]bool{}
				}
				earlier[dep][name] = true
			}
		}
	}
	remaining := make(map[string]int, len(candidates))
	for name := range candidates {
		remaining[name] = len(earlier[name])
	}
	roleRank := func(name string) int {
		switch idx[name].Role {
		case plan.RoleApp:
			return 0
		case plan.RoleSidecar:
			return 1
		case plan.RoleNativeSidecar:
			return 2
		default:
			return 3
		}
	}
	assigned := make(map[string]bool, len(candidates))
	var waves [][]string
	for len(assigned) < len(candidates) {
		var ready []string
		for name := range candidates {
			if !assigned[name] && remaining[name] == 0 {
				ready = append(ready, name)
			}
		}
		if len(ready) == 0 {
			// The spec was validated acyclic; this only guards against a
			// malformed in-memory candidate set. Emit the remainder as one
			// deterministic wave rather than spinning forever.
			var rest []string
			for name := range candidates {
				if !assigned[name] {
					rest = append(rest, name)
				}
			}
			sort.Strings(rest)
			waves = append(waves, rest)
			break
		}
		sort.Slice(ready, func(i, j int) bool {
			ri, rj := roleRank(ready[i]), roleRank(ready[j])
			if ri != rj {
				return ri < rj
			}
			return ready[i] < ready[j]
		})
		lowest := roleRank(ready[0])
		var group []string
		for _, name := range ready {
			if roleRank(name) == lowest {
				group = append(group, name)
			}
		}
		sort.Strings(group)
		waves = append(waves, group)
		for _, name := range group {
			assigned[name] = true
			for _, dep := range idx[name].DependsOn {
				if candidates[dep] {
					remaining[dep]--
				}
			}
		}
	}
	return waves
}

func deadlineIfLastWave(stops []Stop, i int, deadline time.Time) time.Time {
	wave := stops[i].Wave
	for j := i + 1; j < len(stops); j++ {
		if stops[j].Wave > wave {
			return stops[i].HardDeadline
		}
	}
	return deadline
}

func (p ShutdownPlan) Waves() [][]Stop {
	if len(p.Stops) == 0 {
		return nil
	}
	by := map[int][]Stop{}
	var keys []int
	for _, s := range p.Stops {
		if _, ok := by[s.Wave]; !ok {
			keys = append(keys, s.Wave)
		}
		by[s.Wave] = append(by[s.Wave], s)
	}
	sort.Ints(keys)
	out := make([][]Stop, 0, len(keys))
	for _, k := range keys {
		out = append(out, by[k])
	}
	return out
}

func (p ShutdownPlan) Validate() error {
	if p.PodUID == "" || p.Generation < 1 {
		return errors.New("invalid pod identity")
	}
	if p.Deadline.Before(p.StartedAt) {
		return errors.New("deadline before start")
	}
	seen := map[string]bool{}
	lastWave := -1
	for _, s := range p.Stops {
		if seen[s.Container] {
			return fmt.Errorf("duplicate stop %s", s.Container)
		}
		seen[s.Container] = true
		if s.Wave < lastWave {
			return errors.New("stops not sorted by wave")
		}
		lastWave = s.Wave
		if s.SoftDeadline.After(s.HardDeadline) || s.HardDeadline.After(p.Deadline) {
			return fmt.Errorf("invalid deadlines for %s", s.Container)
		}
		if s.Identity.Container != s.Container {
			return fmt.Errorf("identity mismatch for %s", s.Container)
		}
	}
	return nil
}
