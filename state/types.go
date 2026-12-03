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
}

type ExitReceipt struct {
	Identity   Identity  `json:"identity"`
	ExitCode   int       `json:"exit_code"`
	Signal     string    `json:"signal,omitempty"`
	ObservedAt time.Time `json:"observed_at"`
	Expected   bool      `json:"expected"`
}

type ContainerState struct {
	Name    string         `json:"name"`
	Role    plan.Role      `json:"role"`
	Phase   ContainerPhase `json:"phase"`
	Attempt int64          `json:"attempt"`
	// IdentityGeneration is the pod generation carried by the current attempt.
	// A process retained across a handoff keeps its original generation even
	// though PodState.Generation has advanced; replacements and adoptions take
	// the generation handed off to.
	IdentityGeneration int64         `json:"identity_generation,omitempty"`
	PID                int           `json:"pid,omitempty"`
	StartedAt          time.Time     `json:"started_at,omitempty"`
	ReadyAt            time.Time     `json:"ready_at,omitempty"`
	StoppedAt          time.Time     `json:"stopped_at,omitempty"`
	Probes             ProbeCounters `json:"probes"`
	LastExit           *ExitReceipt  `json:"last_exit,omitempty"`
	RestartDue         time.Time     `json:"restart_due,omitempty"`
	StopReason         string        `json:"stop_reason,omitempty"`
}

func (c ContainerState) identityGeneration(p *PodState) int64 {
	if c.IdentityGeneration > 0 {
		return c.IdentityGeneration
	}
	return p.Generation
}

func (c ContainerState) Identity(p *PodState) Identity {
	return Identity{PodUID: p.UID, PodGeneration: c.identityGeneration(p), Container: c.Name, Attempt: c.Attempt}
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
	// Replaying marks a state being rebuilt from its ledger. Events then seed
	// per-container identity generations and structural changes, since the
	// skeleton may have been built from a later-generation spec. It is never
	// persisted and is cleared once replay completes.
	Replaying bool `json:"-"`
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
		p.Containers[c.Name] = &ContainerState{Name: c.Name, Role: c.Role, Phase: ContainerWaiting, IdentityGeneration: spec.Generation}
	}
	return p, nil
}

// NewReplayBase builds the starting point for ledger replay. Container slots
// carry no identity generation until an attempt-started event establishes it,
// and handoff events own structural changes.
func NewReplayBase(spec plan.Spec, now time.Time) (*PodState, error) {
	p, err := NewPod(spec, now)
	if err != nil {
		return nil, err
	}
	p.Replaying = true
	for _, c := range p.Containers {
		c.IdentityGeneration = 0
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
		if c.IdentityGeneration > p.Generation {
			return fmt.Errorf("container %s carries future generation %d", name, c.IdentityGeneration)
		}
	}
	return nil
}
