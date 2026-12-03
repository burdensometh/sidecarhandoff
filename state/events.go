package state

import (
	"encoding/json"
	"fmt"
	"time"
)

type EventType string

const (
	EventPodCreated       EventType = "pod-created"
	EventPodPhase         EventType = "pod-phase"
	EventAttemptStarted   EventType = "attempt-started"
	EventProbeObserved    EventType = "probe-observed"
	EventContainerReady   EventType = "container-ready"
	EventStopRequested    EventType = "stop-requested"
	EventExitObserved     EventType = "exit-observed"
	EventAttemptExitLate  EventType = "attempt-exit-late"
	EventAttemptLost      EventType = "attempt-lost"
	EventRestartScheduled EventType = "restart-scheduled"
	EventDeadlineSet      EventType = "termination-deadline-set"
	EventPodFinished      EventType = "pod-finished"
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
	Kind    string `json:"kind"`
	Success bool   `json:"success"`
	Message string `json:"message,omitempty"`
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
		if c.Phase == ContainerTerminated && !c.Role.LongRunning() {
			return fmt.Errorf("terminated init %s cannot be restarted", c.Name)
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
	case EventAttemptExitLate:
		// A receipt for an attempt that is no longer current (the coordinator
		// declared it lost and started a replacement). It is recorded for the
		// historical record only: it must never terminate, restart, or otherwise
		// disturb the current attempt.
		c, err := container()
		if err != nil {
			return err
		}
		if e.Identity == nil {
			return fmt.Errorf("late exit missing identity")
		}
		if e.Identity.PodUID != p.UID || e.Identity.PodGeneration != p.Generation || e.Identity.Container != c.Name {
			return fmt.Errorf("late exit names foreign identity %s", e.Identity.String())
		}
		if e.Identity.Attempt > c.Attempt {
			return fmt.Errorf("late exit for future attempt %s", e.Identity.String())
		}
		if e.Identity.Attempt == c.Attempt && c.Phase != ContainerLost {
			return fmt.Errorf("late exit for current attempt %s", e.Identity.String())
		}
		v, err := decode[ExitReceipt](e.Payload)
		if err != nil {
			return err
		}
		if v.Identity != *e.Identity {
			return fmt.Errorf("late exit payload identity mismatch")
		}
		for _, old := range c.History {
			if old.Identity == v.Identity {
				return fmt.Errorf("duplicate late exit for %s", v.Identity.String())
			}
		}
		c.History = append(c.History, v)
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
	e, err := NewEvent(m.now(), EventProbeObserved, ProbePayload{Kind: kind, Success: success, Message: message})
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
	if m.Pod == nil {
		return fmt.Errorf("machine has no pod")
	}
	c, ok := m.Pod.Containers[r.Identity.Container]
	if !ok {
		return fmt.Errorf("unknown container %s", r.Identity.Container)
	}
	if r.Identity.PodUID != m.Pod.UID || r.Identity.PodGeneration != m.Pod.Generation {
		return fmt.Errorf("foreign exit identity %s", r.Identity.String())
	}
	current := c.Identity(m.Pod)
	if r.Identity != current || c.Phase == ContainerLost {
		// The receipt belongs to an attempt that has been superseded or
		// declared lost. It can only be recorded as history; it must never
		// terminate, restart, or otherwise affect the current attempt.
		return m.LateExit(r)
	}
	e, err := NewEvent(r.ObservedAt, EventExitObserved, r)
	if err != nil {
		return err
	}
	e.Identity = &r.Identity
	return m.Commit(e)
}

// LateExit records an exit receipt for a superseded attempt as history. It
// is deliberately separate from Exit so that callers can state their intent
// unambiguously.
func (m *Machine) LateExit(r ExitReceipt) error {
	if m.Pod == nil {
		return fmt.Errorf("machine has no pod")
	}
	c, ok := m.Pod.Containers[r.Identity.Container]
	if !ok {
		return fmt.Errorf("unknown container %s", r.Identity.Container)
	}
	if r.Identity.PodUID != m.Pod.UID || r.Identity.PodGeneration != m.Pod.Generation {
		return fmt.Errorf("foreign exit identity %s", r.Identity.String())
	}
	if r.Identity.Attempt < 1 || r.Identity.Attempt > c.Attempt {
		return fmt.Errorf("late exit for attempt outside recorded range %s", r.Identity.String())
	}
	if r.Identity.Attempt == c.Attempt && c.Phase != ContainerLost {
		return fmt.Errorf("late exit for live attempt %s", r.Identity.String())
	}
	e, err := NewEvent(r.ObservedAt, EventAttemptExitLate, r)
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
func (m *Machine) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now().UTC()
}
