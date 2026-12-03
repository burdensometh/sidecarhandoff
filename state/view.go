package state

import (
	"fmt"
	"sidecarhandoff/plan"
	"sort"
	"time"
)

type ContainerView struct {
	Name     string         `json:"name"`
	Role     plan.Role      `json:"role"`
	Identity *Identity      `json:"identity,omitempty"`
	Phase    ContainerPhase `json:"phase"`
	Ready    bool           `json:"ready"`
	ExitCode *int           `json:"exit_code,omitempty"`
	Age      time.Duration  `json:"age"`
}
type PodView struct {
	UID        string              `json:"uid"`
	Generation int64               `json:"generation"`
	Phase      PodPhase            `json:"phase"`
	Sequence   uint64              `json:"sequence"`
	Deadline   *time.Time          `json:"deadline,omitempty"`
	Containers []ContainerView     `json:"containers"`
	Blocking   map[string][]string `json:"blocking"`
}

func View(spec plan.Spec, pod *PodState, now time.Time) (PodView, error) {
	if pod == nil {
		return PodView{}, fmt.Errorf("nil pod")
	}
	if spec.UID != pod.UID || spec.Generation != pod.Generation {
		return PodView{}, fmt.Errorf("spec state identity mismatch")
	}
	v := PodView{UID: pod.UID, Generation: pod.Generation, Phase: pod.Phase, Sequence: pod.Sequence, Blocking: map[string][]string{}}
	if !pod.TerminationDeadline.IsZero() {
		d := pod.TerminationDeadline
		v.Deadline = &d
	}
	idx := spec.Index()
	names := pod.Names()
	for _, name := range names {
		c := pod.Containers[name]
		cv := ContainerView{Name: name, Role: c.Role, Phase: c.Phase, Ready: c.Phase == ContainerReady}
		if c.Attempt > 0 {
			id := c.Identity(pod)
			cv.Identity = &id
		}
		if !c.StartedAt.IsZero() {
			cv.Age = now.Sub(c.StartedAt)
			if cv.Age < 0 {
				cv.Age = 0
			}
		}
		if c.LastExit != nil {
			code := c.LastExit.ExitCode
			cv.ExitCode = &code
		}
		v.Containers = append(v.Containers, cv)
		var blocked []string
		for _, dep := range idx[name].DependsOn {
			d := pod.Containers[dep]
			if d.Role == plan.RoleInit {
				if d.Phase != ContainerTerminated || d.LastExit == nil || d.LastExit.ExitCode != 0 {
					blocked = append(blocked, dep)
				}
			} else if d.Phase != ContainerReady {
				blocked = append(blocked, dep)
			}
		}
		if len(blocked) > 0 {
			sort.Strings(blocked)
			v.Blocking[name] = blocked
		}
	}
	return v, nil
}

type InvariantIssue struct {
	Container string `json:"container,omitempty"`
	Code      string `json:"code"`
	Detail    string `json:"detail"`
}

func CheckInvariants(spec plan.Spec, p *PodState) []InvariantIssue {
	var out []InvariantIssue
	if p == nil {
		return []InvariantIssue{{Code: "nil-pod", Detail: "state is nil"}}
	}
	idx := spec.Index()
	for name, c := range p.Containers {
		decl, ok := idx[name]
		if !ok {
			out = append(out, InvariantIssue{Container: name, Code: "undeclared-container", Detail: "state has no matching spec entry"})
			continue
		}
		if decl.Role != c.Role {
			out = append(out, InvariantIssue{Container: name, Code: "role-drift", Detail: fmt.Sprintf("spec=%s state=%s", decl.Role, c.Role)})
		}
		if c.Attempt > 0 && c.IdentityGeneration == 0 {
			out = append(out, InvariantIssue{Container: name, Code: "missing-identity-generation", Detail: string(c.Phase)})
		}
		if c.IdentityGeneration > p.Generation {
			out = append(out, InvariantIssue{Container: name, Code: "future-identity-generation", Detail: fmt.Sprintf("identity=%d pod=%d", c.IdentityGeneration, p.Generation)})
		}
		if (c.Phase == ContainerRunning || c.Phase == ContainerReady || c.Phase == ContainerStopping) && c.PID == 0 {
			out = append(out, InvariantIssue{Container: name, Code: "live-without-pid", Detail: string(c.Phase)})
		}
		if c.Phase == ContainerReady && !c.Role.LongRunning() {
			out = append(out, InvariantIssue{Container: name, Code: "classic-init-ready", Detail: "classic init must terminate successfully instead of remaining ready"})
		}
		if c.LastExit != nil && c.LastExit.Identity.Attempt != c.Attempt {
			// A handoff retains the retired attempt's receipt as a historical
			// fact under its own generation; only same-generation mismatches
			// are genuine foreign receipts.
			if c.LastExit.Identity.PodGeneration == c.identityGeneration(p) {
				out = append(out, InvariantIssue{Container: name, Code: "foreign-exit", Detail: c.LastExit.Identity.String()})
			}
		}
	}
	for name := range idx {
		if p.Containers[name] == nil {
			out = append(out, InvariantIssue{Container: name, Code: "missing-state", Detail: "declared container absent"})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Container == out[j].Container {
			return out[i].Code < out[j].Code
		}
		return out[i].Container < out[j].Container
	})
	return out
}
