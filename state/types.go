package state

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"sidecarhandoff/plan"
)

type PodPhase string

const (
	PodPending     PodPhase = "pending"
	PodStarting    PodPhase = "starting"
	PodRunning     PodPhase = "running"
	PodTerminating PodPhase = "terminating"
	PodSucceeded   PodPhase = "succeeded"
	PodFailed      PodPhase = "failed"
)

type ContainerPhase string

const (
	ContainerWaiting    ContainerPhase = "waiting"
	ContainerStarting   ContainerPhase = "starting"
	ContainerRunning    ContainerPhase = "running"
	ContainerReady      ContainerPhase = "ready"
	ContainerStopping   ContainerPhase = "stopping"
	ContainerTerminated ContainerPhase = "terminated"
	ContainerLost       ContainerPhase = "lost"
)

type Identity struct {
	PodUID        string `json:"pod_uid"`
	PodGeneration int64  `json:"pod_generation"`
	Container     string `json:"container"`
	Attempt       int64  `json:"attempt"`
}

func (id Identity) String() string {
	return fmt.Sprintf("%s/%d/%s/%d", id.PodUID, id.PodGeneration, id.Container, id.Attempt)
}

func (id Identity) Valid() bool {
	return id.PodUID != "" && id.PodGeneration > 0 && id.Container != "" && id.Attempt > 0
}

type ProbeCounters struct {
	StartupSuccess   int       `json:"startup_success"`
	StartupFailure   int       `json:"startup_failure"`
	ReadinessSuccess int       `json:"readiness_success"`
	ReadinessFailure int       `json:"readiness_failure"`
	LastObservedAt   time.Time `json:"last_observed_at,omitempty"`
	// LastMaintenanceFence is the fence of the maintenance window active when
	// the latest observation was made, or zero outside maintenance. It lets the
	// state machine distinguish a fresh post-maintenance verdict from one made
	// during the window even when both share a timestamp.
	LastMaintenanceFence int64 `json:"last_maintenance_fence,omitempty"`
}

type ExitReceipt struct {
	Identity   Identity  `json:"identity"`
	ExitCode   int       `json:"exit_code"`
	Signal     string    `json:"signal,omitempty"`
	ObservedAt time.Time `json:"observed_at"`
	Expected   bool      `json:"expected"`
}

// Maintenance records a temporary admission cordon for a still-running sidecar.
// The process keeps serving consumers that started before maintenance; only new
// consumers are gated until a fresh probe readmits the attempt. Fence increments
// on every maintenance cycle so stale verdicts from an earlier cycle can never
// restore admission.
type Maintenance struct {
	StartedAt    time.Time `json:"started_at"`
	EndedAt      time.Time `json:"end_at,omitempty"`
	ReadmittedAt time.Time `json:"readmitted_at,omitempty"`
	Reason       string    `json:"reason,omitempty"`
	Fence        int64     `json:"fence"`
}

// Active reports whether maintenance is currently in force (admission cordoned).
func (m *Maintenance) Active() bool { return m != nil && m.EndedAt.IsZero() }

// AwaitingReadmission reports whether maintenance ended but a fresh verdict has
// not yet restored admission.
func (m *Maintenance) AwaitingReadmission() bool {
	return m != nil && !m.EndedAt.IsZero() && m.ReadmittedAt.IsZero()
}

type ContainerState struct {
	Name        string         `json:"name"`
	Role        plan.Role      `json:"role"`
	Phase       ContainerPhase `json:"phase"`
	Attempt     int64          `json:"attempt"`
	PID         int            `json:"pid,omitempty"`
	StartedAt   time.Time      `json:"started_at,omitempty"`
	ReadyAt     time.Time      `json:"ready_at,omitempty"`
	StoppedAt   time.Time      `json:"stopped_at,omitempty"`
	Probes      ProbeCounters  `json:"probes"`
	LastExit    *ExitReceipt   `json:"last_exit,omitempty"`
	RestartDue  time.Time      `json:"restart_due,omitempty"`
	StopReason  string         `json:"stop_reason,omitempty"`
	Maintenance *Maintenance   `json:"maintenance,omitempty"`
}

// AdmissionOpen reports whether newly started dependants may use this container.
// It closes when maintenance begins and reopens only after readmission; the
// running phase is deliberately irrelevant so existing consumers keep being served.
func (c ContainerState) AdmissionOpen() bool {
	return c.Maintenance == nil || !c.Maintenance.ReadmittedAt.IsZero()
}

func (c ContainerState) Identity(p *PodState) Identity {
	return Identity{PodUID: p.UID, PodGeneration: p.Generation, Container: c.Name, Attempt: c.Attempt}
}

type PodState struct {
	UID                 string                     `json:"uid"`
	Generation          int64                      `json:"generation"`
	Name                string                     `json:"name"`
	SpecDigest          string                     `json:"spec_digest"`
	Phase               PodPhase                   `json:"phase"`
	Containers          map[string]*ContainerState `json:"containers"`
	Sequence            uint64                     `json:"sequence"`
	CreatedAt           time.Time                  `json:"created_at"`
	UpdatedAt           time.Time                  `json:"updated_at"`
	TerminationDeadline time.Time                  `json:"termination_deadline,omitempty"`
	Failure             string                     `json:"failure,omitempty"`
}

func NewPod(spec plan.Spec, now time.Time) (*PodState, error) {
	if err := plan.Validate(spec); err != nil {
		return nil, err
	}
	digest, err := spec.Digest()
	if err != nil {
		return nil, err
	}
	p := &PodState{UID: spec.UID, Generation: spec.Generation, Name: spec.Name, SpecDigest: digest, Phase: PodPending, Containers: map[string]*ContainerState{}, CreatedAt: now, UpdatedAt: now}
	for _, c := range spec.Containers {
		p.Containers[c.Name] = &ContainerState{Name: c.Name, Role: c.Role, Phase: ContainerWaiting}
	}
	return p, nil
}

func (p *PodState) Clone() *PodState {
	if p == nil {
		return nil
	}
	o := *p
	o.Containers = make(map[string]*ContainerState, len(p.Containers))
	for k, v := range p.Containers {
		c := *v
		if v.LastExit != nil {
			e := *v.LastExit
			c.LastExit = &e
		}
		if v.Maintenance != nil {
			m := *v.Maintenance
			c.Maintenance = &m
		}
		o.Containers[k] = &c
	}
	return &o
}

func (p *PodState) CurrentIdentity(name string) (Identity, error) {
	c, ok := p.Containers[name]
	if !ok {
		return Identity{}, fmt.Errorf("unknown container %s", name)
	}
	if c.Attempt < 1 {
		return Identity{}, fmt.Errorf("container %s has no attempt", name)
	}
	return c.Identity(p), nil
}

func (p *PodState) Names() []string {
	out := make([]string, 0, len(p.Containers))
	for n := range p.Containers {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

func (p *PodState) AllAppsTerminated() bool {
	found := false
	for _, c := range p.Containers {
		if c.Role == plan.RoleApp {
			found = true
			if c.Phase != ContainerTerminated {
				return false
			}
		}
	}
	return found
}

func (p *PodState) AllTerminated() bool {
	for _, c := range p.Containers {
		if c.Phase != ContainerTerminated {
			return false
		}
	}
	return true
}

func (p *PodState) Validate() error {
	if p.UID == "" || p.Generation < 1 {
		return errors.New("invalid pod identity")
	}
	if len(p.Containers) == 0 {
		return errors.New("pod has no containers")
	}
	for name, c := range p.Containers {
		if c == nil || c.Name != name {
			return fmt.Errorf("invalid container map entry %s", name)
		}
		if c.PID != 0 && c.Attempt == 0 {
			return fmt.Errorf("container %s has pid without attempt", name)
		}
		if c.LastExit != nil && c.LastExit.Identity.Container != name {
			return fmt.Errorf("container %s has foreign exit receipt", name)
		}
		if c.Phase == ContainerTerminated && c.PID != 0 {
			return fmt.Errorf("terminated container %s retains pid", name)
		}
		if c.Maintenance != nil {
			if c.Role != plan.RoleSidecar && c.Role != plan.RoleNativeSidecar {
				return fmt.Errorf("container %s cannot carry maintenance for role %s", name, c.Role)
			}
			m := c.Maintenance
			if m.Fence < 1 {
				return fmt.Errorf("container %s has maintenance without fence", name)
			}
			if m.StartedAt.IsZero() {
				return fmt.Errorf("container %s has maintenance without start time", name)
			}
			if !m.EndedAt.IsZero() && m.EndedAt.Before(m.StartedAt) {
				return fmt.Errorf("container %s maintenance ended before it began", name)
			}
			if !m.ReadmittedAt.IsZero() {
				if m.EndedAt.IsZero() {
					return fmt.Errorf("container %s readmitted while maintenance active", name)
				}
				if m.ReadmittedAt.Before(m.EndedAt) {
					return fmt.Errorf("container %s readmitted before maintenance ended", name)
				}
			}
		}
	}
	return nil
}
