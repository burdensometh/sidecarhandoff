package terminate

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"sidecarhandoff/plan"
	"sidecarhandoff/state"
)

type Stop struct {
	Container    string         `json:"container"`
	Identity     state.Identity `json:"identity"`
	Wave         int            `json:"wave"`
	SoftDeadline time.Time      `json:"soft_deadline"`
	HardDeadline time.Time      `json:"hard_deadline"`
	Weight       int            `json:"weight"`
}

type ShutdownPlan struct {
	PodUID     string    `json:"pod_uid"`
	Generation int64     `json:"generation"`
	StartedAt  time.Time `json:"started_at"`
	Deadline   time.Time `json:"deadline"`
	Stops      []Stop    `json:"stops"`
}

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
		deadline = now
	}
	reverse, err := plan.ReverseWaves(spec)
	if err != nil {
		return ShutdownPlan{}, err
	}
	idx := spec.Index()
	remaining := deadline.Sub(now)
	totalWeight := 0
	for _, c := range spec.Containers {
		s := pod.Containers[c.Name]
		if c.Role.LongRunning() && s != nil && s.Attempt > 0 && stoppable(s) {
			w := c.StopWeight
			if w <= 0 {
				w = 1
			}
			totalWeight += w
		}
	}
	result := ShutdownPlan{PodUID: pod.UID, Generation: pod.Generation, StartedAt: now, Deadline: deadline}
	if totalWeight == 0 {
		return result, nil
	}
	cursor := now
	for wi, wave := range reverse {
		var names []string
		waveWeight := 0
		for _, name := range wave.Containers {
			c := idx[name]
			s := pod.Containers[name]
			if !c.Role.LongRunning() || s == nil || s.Attempt == 0 || !stoppable(s) {
				continue
			}
			names = append(names, name)
			weight := c.StopWeight
			if weight <= 0 {
				weight = 1
			}
			waveWeight += weight
		}
		if len(names) == 0 {
			continue
		}
		sort.Strings(names)
		slice := time.Duration(int64(remaining) * int64(waveWeight) / int64(totalWeight))
		if slice <= 0 {
			slice = time.Nanosecond
		}
		waveEnd := cursor.Add(slice)
		if waveEnd.After(deadline) {
			waveEnd = deadline
		}
		softSpan := time.Duration(float64(waveEnd.Sub(cursor)) * 0.8)
		soft := cursor.Add(softSpan)
		for _, name := range names {
			c := idx[name]
			weight := c.StopWeight
			if weight <= 0 {
				weight = 1
			}
			id, err := pod.CurrentIdentity(name)
			if err != nil {
				return ShutdownPlan{}, err
			}
			result.Stops = append(result.Stops, Stop{Container: name, Identity: id, Wave: wi, SoftDeadline: soft, HardDeadline: waveEnd, Weight: weight})
		}
		cursor = waveEnd
	}
	for i := range result.Stops {
		result.Stops[i].HardDeadline = deadlineIfLastWave(result.Stops, i, deadline)
	}
	return result, nil
}

// stoppable reports whether the container currently has an attempt that a
// shutdown should still signal. A terminated container is already gone, and a
// lost attempt has no handle left in this coordinator.
func stoppable(s *state.ContainerState) bool {
	return s.Phase != state.ContainerTerminated && s.Phase != state.ContainerLost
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
