package state

import (
	"encoding/json"
	"fmt"
	"time"

	"sidecarhandoff/plan"
)

type EventType string

const (
	EventPodCreated         EventType = "pod-created"
	EventPodPhase           EventType = "pod-phase"
	EventAttemptStarted     EventType = "attempt-started"
	EventProbeObserved      EventType = "probe-observed"
	EventContainerReady     EventType = "container-ready"
	EventStopRequested      EventType = "stop-requested"
	EventExitObserved       EventType = "exit-observed"
	EventAttemptLost        EventType = "attempt-lost"
	EventRestartScheduled   EventType = "restart-scheduled"
	EventDeadlineSet        EventType = "termination-deadline-set"
	EventPodFinished        EventType = "pod-finished"
	EventMaintenanceBegan   EventType = "maintenance-began"
	EventMaintenanceEnded   EventType = "maintenance-ended"
	EventMaintenanceReadmit EventType = "maintenance-readmitted"
)

type Event struct {
	Sequence  uint64          `json:"sequence"`
	At        time.Time       `json:"at"`
	Type      EventType       `json:"type"`
	Identity  *Identity       `json:"identity,omitempty"`
	Container string          `json:"container,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
}

func NewEvent(at time.Time, typ EventType, value any) (Event, error) {
	e := Event{At: at, Type: typ}
	if value != nil {
		b, err := json.Marshal(value)
		if err != nil {
			return Event{}, err
		}
		e.Payload = b
	}
	return e, nil
}

type PhasePayload struct {
	Phase   PodPhase `json:"phase"`
	Failure string   `json:"failure,omitempty"`
}
type StartPayload struct {
	PID int `json:"pid"`
}
type ProbePayload struct {
	Kind             string `json:"kind"`
	Success          bool   `json:"success"`
	Message          string `json:"message,omitempty"`
	MaintenanceFence int64  `json:"maintenance_fence,omitempty"`
}
type StopPayload struct {
	Reason string `json:"reason"`
	Signal string `json:"signal,omitempty"`
}
type RestartPayload struct {
	Due    time.Time `json:"due"`
	Reason string    `json:"reason"`
}
type DeadlinePayload struct {
	Deadline time.Time `json:"deadline"`
}
type MaintenancePayload struct {
	Reason string `json:"reason,omitempty"`
}

func decode[T any](raw json.RawMessage) (T, error) {
	var v T
	err := json.Unmarshal(raw, &v)
	return v, err
}

func Apply(p *PodState, e Event) error {
	if p == nil {
		return fmt.Errorf("nil pod state")
	}
	if e.Sequence != p.Sequence+1 {
		return fmt.Errorf("sequence gap: have %d event %d", p.Sequence, e.Sequence)
	}
	if e.At.Before(p.CreatedAt) {
		return fmt.Errorf("event %d predates pod", e.Sequence)
	}
	container := func() (*ContainerState, error) {
		name := e.Container
		if e.Identity != nil {
			name = e.Identity.Container
		}
		c, ok := p.Containers[name]
		if !ok {
			return nil, fmt.Errorf("event %d names unknown container %s", e.Sequence, name)
		}
		return c, nil
	}
	switch e.Type {
	case EventPodCreated:
		if p.Sequence != 0 {
			return fmt.Errorf("pod-created after sequence zero")
		}
	case EventPodPhase:
		v, err := decode[PhasePayload](e.Payload)
		if err != nil {
			return err
		}
		p.Phase = v.Phase
		p.Failure = v.Failure
	case EventAttemptStarted:
		c, err := container()
		if err != nil {
			return err
		}
		if e.Identity == nil || !e.Identity.Valid() {
			return fmt.Errorf("start missing identity")
		}
		if e.Identity.PodUID != p.UID || e.Identity.PodGeneration != p.Generation {
			return fmt.Errorf("foreign start identity")
		}
		if e.Identity.Attempt != c.Attempt+1 {
			return fmt.Errorf("attempt jump for %s", c.Name)
		}
		v, err := decode[StartPayload](e.Payload)
		if err != nil {
			return err
		}
		c.Attempt = e.Identity.Attempt
		c.PID = v.PID
		c.Phase = ContainerRunning
		c.StartedAt = e.At
		c.ReadyAt = time.Time{}
		c.StoppedAt = time.Time{}
		c.LastExit = nil
		c.Probes = ProbeCounters{}
		// A fresh attempt is a new process identity: maintenance of the old
		// attempt cannot carry over, so admission starts open again.
		c.Maintenance = nil
	case EventProbeObserved:
		c, err := container()
		if err != nil {
			return err
		}
		if err = match(p, c, e.Identity); err != nil {
			return err
		}
		v, err := decode[ProbePayload](e.Payload)
		if err != nil {
			return err
		}
		c.Probes.LastObservedAt = e.At
		c.Probes.LastMaintenanceFence = v.MaintenanceFence
		if v.Kind == "startup" {
			if v.Success {
				c.Probes.StartupSuccess++
				c.Probes.StartupFailure = 0
			} else {
				c.Probes.StartupFailure++
				c.Probes.StartupSuccess = 0
			}
		} else if v.Kind == "readiness" {
			if v.Success {
				c.Probes.ReadinessSuccess++
				c.Probes.ReadinessFailure = 0
			} else {
				c.Probes.ReadinessFailure++
				c.Probes.ReadinessSuccess = 0
			}
		} else {
			return fmt.Errorf("unknown probe kind %s", v.Kind)
		}
	case EventContainerReady:
		c, err := container()
		if err != nil {
			return err
		}
		if err = match(p, c, e.Identity); err != nil {
			return err
		}
		if c.Phase != ContainerRunning && c.Phase != ContainerReady {
			return fmt.Errorf("cannot ready %s from %s", c.Name, c.Phase)
		}
		c.Phase = ContainerReady
		c.ReadyAt = e.At
	case EventStopRequested:
		c, err := container()
		if err != nil {
			return err
		}
		if err = match(p, c, e.Identity); err != nil {
			return err
		}
		v, err := decode[StopPayload](e.Payload)
		if err != nil {
			return err
		}
		c.Phase = ContainerStopping
		c.StopReason = v.Reason
	case EventExitObserved:
		c, err := container()
		if err != nil {
			return err
		}
		if err = match(p, c, e.Identity); err != nil {
			return err
		}
		v, err := decode[ExitReceipt](e.Payload)
		if err != nil {
			return err
		}
		if v.Identity != *e.Identity {
			return fmt.Errorf("exit payload identity mismatch")
		}
		c.LastExit = &v
		c.PID = 0
		c.Phase = ContainerTerminated
		c.StoppedAt = e.At
	case EventAttemptLost:
		c, err := container()
		if err != nil {
			return err
		}
		if err = match(p, c, e.Identity); err != nil {
			return err
		}
		c.PID = 0
		c.Phase = ContainerLost
	case EventRestartScheduled:
		c, err := container()
		if err != nil {
			return err
		}
		v, err := decode[RestartPayload](e.Payload)
		if err != nil {
			return err
		}
		c.RestartDue = v.Due
		c.Phase = ContainerWaiting
	case EventDeadlineSet:
		v, err := decode[DeadlinePayload](e.Payload)
		if err != nil {
			return err
		}
		if !p.TerminationDeadline.IsZero() && p.TerminationDeadline != v.Deadline {
			return fmt.Errorf("termination deadline is immutable")
		}
		p.TerminationDeadline = v.Deadline
		p.Phase = PodTerminating
	case EventPodFinished:
		v, err := decode[PhasePayload](e.Payload)
		if err != nil {
			return err
		}
		if v.Phase != PodSucceeded && v.Phase != PodFailed {
			return fmt.Errorf("invalid final phase %s", v.Phase)
		}
		p.Phase = v.Phase
		p.Failure = v.Failure
	case EventMaintenanceBegan:
		c, err := container()
		if err != nil {
			return err
		}
		if err = match(p, c, e.Identity); err != nil {
			return err
		}
		if c.Role != plan.RoleSidecar && c.Role != plan.RoleNativeSidecar {
			return fmt.Errorf("container %s role %s cannot enter maintenance", c.Name, c.Role)
		}
		if c.Phase != ContainerRunning && c.Phase != ContainerReady {
			return fmt.Errorf("cannot maintain %s in phase %s", c.Name, c.Phase)
		}
		v, err := decode[MaintenancePayload](e.Payload)
		if err != nil {
			return err
		}
		if c.Maintenance != nil && c.Maintenance.Active() {
			return fmt.Errorf("container %s is already in maintenance", c.Name)
		}
		fence := int64(1)
		if c.Maintenance != nil {
			fence = c.Maintenance.Fence + 1
		}
		c.Maintenance = &Maintenance{StartedAt: e.At, Reason: v.Reason, Fence: fence}
	case EventMaintenanceEnded:
		c, err := container()
		if err != nil {
			return err
		}
		if err = match(p, c, e.Identity); err != nil {
			return err
		}
		if !c.Maintenance.Active() {
			return fmt.Errorf("container %s has no active maintenance to end", c.Name)
		}
		// Admission stays closed: ending maintenance must not revive the
		// cordon on stale probe evidence. A fresh readmission event is required.
		c.Maintenance.EndedAt = e.At
	case EventMaintenanceReadmit:
		c, err := container()
		if err != nil {
			return err
		}
		if err = match(p, c, e.Identity); err != nil {
			return err
		}
		m := c.Maintenance
		if !m.AwaitingReadmission() {
			return fmt.Errorf("container %s is not awaiting maintenance readmission", c.Name)
		}
		// Fence against old verdicts. The authorizing observation must be
		// strictly newer than the window:
		//   - an observation during the window carries the window's fence;
		//   - one before the window predates StartedAt;
		//   - only a post-window verdict carries no fence and lands at or after
		//     EndedAt, even under a coarse clock that shares one timestamp.
		// A container that never ran probes has no stale evidence and is
		// readmitted directly.
		if !c.Probes.LastObservedAt.IsZero() {
			fresh := c.Probes.LastMaintenanceFence == 0 &&
				!c.Probes.LastObservedAt.Before(m.EndedAt) &&
				c.Probes.LastObservedAt.After(m.StartedAt)
			if !fresh {
				return fmt.Errorf("stale probe evidence cannot readmit %s", c.Name)
			}
			if c.Probes.ReadinessSuccess == 0 && c.Probes.StartupSuccess == 0 {
				return fmt.Errorf("container %s needs a fresh successful probe before readmission", c.Name)
			}
		}
		m.ReadmittedAt = e.At
	default:
		return fmt.Errorf("unknown event type %s", e.Type)
	}
	p.Sequence = e.Sequence
	p.UpdatedAt = e.At
	return p.Validate()
}

func match(p *PodState, c *ContainerState, id *Identity) error {
	if id == nil {
		return fmt.Errorf("missing identity")
	}
	expected := c.Identity(p)
	if *id != expected {
		return fmt.Errorf("stale identity %s, current %s", id.String(), expected.String())
	}
	return nil
}

type Machine struct {
	Pod  *PodState
	Sink func(Event) error
	Now  func() time.Time
}

func (m *Machine) Commit(e Event) error {
	if m.Pod == nil {
		return fmt.Errorf("machine has no pod")
	}
	if e.At.IsZero() {
		if m.Now != nil {
			e.At = m.Now()
		} else {
			e.At = time.Now().UTC()
		}
	}
	e.Sequence = m.Pod.Sequence + 1
	next := m.Pod.Clone()
	if err := Apply(next, e); err != nil {
		return err
	}
	if m.Sink != nil {
		if err := m.Sink(e); err != nil {
			return err
		}
	}
	m.Pod = next
	return nil
}

func (m *Machine) Start(name string, pid int) (Identity, error) {
	c, ok := m.Pod.Containers[name]
	if !ok {
		return Identity{}, fmt.Errorf("unknown container %s", name)
	}
	id := Identity{PodUID: m.Pod.UID, PodGeneration: m.Pod.Generation, Container: name, Attempt: c.Attempt + 1}
	e, err := NewEvent(m.now(), EventAttemptStarted, StartPayload{PID: pid})
	if err != nil {
		return Identity{}, err
	}
	e.Identity = &id
	if err = m.Commit(e); err != nil {
		return Identity{}, err
	}
	return id, nil
}
func (m *Machine) Probe(id Identity, kind string, success bool, message string) error {
	c, ok := m.Pod.Containers[id.Container]
	if !ok {
		return fmt.Errorf("unknown container %s", id.Container)
	}
	var fence int64
	if c.Maintenance != nil && c.Maintenance.Active() {
		fence = c.Maintenance.Fence
	}
	e, err := NewEvent(m.now(), EventProbeObserved, ProbePayload{Kind: kind, Success: success, Message: message, MaintenanceFence: fence})
	if err != nil {
		return err
	}
	e.Identity = &id
	return m.Commit(e)
}
func (m *Machine) Ready(id Identity) error {
	e, err := NewEvent(m.now(), EventContainerReady, nil)
	if err != nil {
		return err
	}
	e.Identity = &id
	return m.Commit(e)
}
func (m *Machine) Stop(id Identity, reason, signal string) error {
	e, err := NewEvent(m.now(), EventStopRequested, StopPayload{Reason: reason, Signal: signal})
	if err != nil {
		return err
	}
	e.Identity = &id
	return m.Commit(e)
}
func (m *Machine) Exit(r ExitReceipt) error {
	e, err := NewEvent(r.ObservedAt, EventExitObserved, r)
	if err != nil {
		return err
	}
	e.Identity = &r.Identity
	return m.Commit(e)
}
func (m *Machine) Deadline(t time.Time) error {
	e, err := NewEvent(m.now(), EventDeadlineSet, DeadlinePayload{Deadline: t})
	if err != nil {
		return err
	}
	return m.Commit(e)
}
func (m *Machine) Phase(p PodPhase, failure string) error {
	e, err := NewEvent(m.now(), EventPodPhase, PhasePayload{Phase: p, Failure: failure})
	if err != nil {
		return err
	}
	return m.Commit(e)
}

// BeginMaintenance cordons a running sidecar against new consumers without
// touching its process, phase, or already-served consumers.
func (m *Machine) BeginMaintenance(id Identity, reason string) error {
	e, err := NewEvent(m.now(), EventMaintenanceBegan, MaintenancePayload{Reason: reason})
	if err != nil {
		return err
	}
	e.Identity = &id
	return m.Commit(e)
}

// EndMaintenance lifts the active cordon period; admission remains closed until
// Readmit records a fresh verdict.
func (m *Machine) EndMaintenance(id Identity) error {
	e, err := NewEvent(m.now(), EventMaintenanceEnded, nil)
	if err != nil {
		return err
	}
	e.Identity = &id
	return m.Commit(e)
}

// Readmit restores admission for a sidecar whose maintenance has ended.
func (m *Machine) Readmit(id Identity) error {
	e, err := NewEvent(m.now(), EventMaintenanceReadmit, nil)
	if err != nil {
		return err
	}
	e.Identity = &id
	return m.Commit(e)
}
func (m *Machine) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now().UTC()
}
