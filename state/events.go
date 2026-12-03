package state

import (
	"encoding/json"
	"fmt"
	"time"

	"sidecarhandoff/plan"
)

type EventType string

const (
	EventPodCreated        EventType = "pod-created"
	EventPodPhase          EventType = "pod-phase"
	EventAttemptStarted    EventType = "attempt-started"
	EventProbeObserved     EventType = "probe-observed"
	EventContainerReady    EventType = "container-ready"
	EventStopRequested     EventType = "stop-requested"
	EventExitObserved      EventType = "exit-observed"
	EventAttemptLost       EventType = "attempt-lost"
	EventRestartScheduled  EventType = "restart-scheduled"
	EventDeadlineSet       EventType = "termination-deadline-set"
	EventPodFinished       EventType = "pod-finished"
	EventGenerationHandoff EventType = "generation-handoff"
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

// HandoffPayload records the exact revision decision so reopening a torn
// handoff replays the same keep/replace/add/remove partition.
type HandoffPayload struct {
	FromGeneration int64             `json:"from_generation"`
	ToGeneration   int64             `json:"to_generation"`
	SpecDigest     string            `json:"spec_digest"`
	Keep           []string          `json:"keep"`
	Replace        []string          `json:"replace"`
	Added          []string          `json:"added"`
	Removed        []string          `json:"removed"`
	Roles          map[string]string `json:"roles,omitempty"`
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
			// During replay, handoff events structurally add and remove
			// containers; a later identity event may reference one not in the
			// latest-spec skeleton. Reconstruct the slot from the event.
			if p.Replaying && e.Identity != nil {
				c = &ContainerState{Name: name, Phase: ContainerWaiting}
				p.Containers[name] = c
				return c, nil
			}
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
		if e.Identity.PodUID != p.UID {
			return fmt.Errorf("foreign start identity")
		}
		if p.Replaying {
			// Replay walks forward through generations; the skeleton was built
			// from the latest spec, so older identity generations are expected.
			expectedAttempt := c.Attempt + 1
			if c.Attempt == 0 {
				expectedAttempt = 1
			}
			if e.Identity.Attempt != expectedAttempt {
				return fmt.Errorf("attempt jump for %s", c.Name)
			}
			if c.Attempt > 0 && e.Identity.PodGeneration != c.identityGeneration(p) {
				return fmt.Errorf("foreign start identity")
			}
			if e.Identity.PodGeneration > p.Generation {
				return fmt.Errorf("start generation %d ahead of pod %d", e.Identity.PodGeneration, p.Generation)
			}
		} else {
			if e.Identity.PodGeneration != c.identityGeneration(p) {
				return fmt.Errorf("foreign start identity")
			}
			if e.Identity.Attempt != c.Attempt+1 {
				return fmt.Errorf("attempt jump for %s", c.Name)
			}
		}
		v, err := decode[StartPayload](e.Payload)
		if err != nil {
			return err
		}
		c.Attempt = e.Identity.Attempt
		c.IdentityGeneration = e.Identity.PodGeneration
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
	case EventGenerationHandoff:
		v, err := decode[HandoffPayload](e.Payload)
		if err != nil {
			return err
		}
		if v.ToGeneration <= v.FromGeneration {
			return fmt.Errorf("handoff target generation must increase")
		}
		if !p.Replaying {
			if v.FromGeneration != p.Generation {
				return fmt.Errorf("handoff from generation %d, pod is %d", v.FromGeneration, p.Generation)
			}
		} else if v.ToGeneration > p.Generation {
			return fmt.Errorf("handoff to generation %d ahead of pod %d", v.ToGeneration, p.Generation)
		}
		keep := stringSet(v.Keep)
		replace := stringSet(v.Replace)
		added := stringSet(v.Added)
		removed := stringSet(v.Removed)
		// During replay the skeleton reflects the final spec, so slots created
		// or removed by intermediate handoffs may be absent or already gone.
		tolerant := p.Replaying
		for name := range keep {
			if _, ok := p.Containers[name]; !ok && !tolerant {
				return fmt.Errorf("handoff keeps unknown container %s", name)
			}
			if replace[name] || added[name] || removed[name] {
				return fmt.Errorf("handoff container %s appears in multiple partitions", name)
			}
		}
		for name := range replace {
			if _, ok := p.Containers[name]; !ok && !tolerant {
				return fmt.Errorf("handoff replaces unknown container %s", name)
			}
		}
		for name := range added {
			if _, ok := p.Containers[name]; ok {
				if !tolerant {
					return fmt.Errorf("handoff adds already present container %s", name)
				}
			} else {
				role := plan.Role(v.Roles[name])
				if !role.Valid() {
					return fmt.Errorf("handoff add %s missing role", name)
				}
				p.Containers[name] = &ContainerState{Name: name, Role: role, Phase: ContainerWaiting, IdentityGeneration: v.ToGeneration}
			}
		}
		// Retired attempts must have stopped and exited before the handoff commits.
		for name := range removed {
			c, ok := p.Containers[name]
			if !ok {
				if tolerant {
					continue
				}
				return fmt.Errorf("handoff removes unknown container %s", name)
			}
			if c.Phase == ContainerRunning || c.Phase == ContainerReady || c.Phase == ContainerStopping {
				return fmt.Errorf("cannot hand off: removed container %s still live", name)
			}
			delete(p.Containers, name)
		}
		for name := range replace {
			c, ok := p.Containers[name]
			if !ok {
				if tolerant {
					continue
				}
				return fmt.Errorf("handoff replaces unknown container %s", name)
			}
			if c.Phase == ContainerRunning || c.Phase == ContainerReady || c.Phase == ContainerStopping {
				return fmt.Errorf("cannot hand off: replaced container %s still live", name)
			}
			if role := plan.Role(v.Roles[name]); role.Valid() {
				c.Role = role
			}
			// Re-arm the slot under the new generation. The previous attempt's
			// exit receipt is retained as a historical fact under its own
			// (old-generation) identity.
			c.IdentityGeneration = v.ToGeneration
			c.Phase = ContainerWaiting
			c.PID = 0
			c.Probes = ProbeCounters{}
			c.StartedAt = time.Time{}
			c.ReadyAt = time.Time{}
			c.StoppedAt = time.Time{}
			c.StopReason = ""
			c.RestartDue = time.Time{}
		}
		for name := range keep {
			// Retained processes keep the generation of the attempt they are
			// actually running; their existing facts stay attributed to it.
			if c, ok := p.Containers[name]; ok && c.IdentityGeneration == 0 {
				c.IdentityGeneration = v.FromGeneration
			}
		}
		if !p.Replaying {
			p.Generation = v.ToGeneration
		}
		p.SpecDigest = v.SpecDigest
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
	if p.Replaying {
		// Replay processes events in ledger order across generations. The
		// skeleton was built from the latest spec, so the recorded identity is
		// authoritative until the events establishing the current one land.
		if id.PodUID != p.UID || id.Container != c.Name {
			return fmt.Errorf("foreign identity %s for %s", id.String(), c.Name)
		}
		if c.Attempt > 0 && id.Attempt != c.Attempt {
			return fmt.Errorf("stale identity %s, current attempt %d", id.String(), c.Attempt)
		}
		return nil
	}
	expected := c.Identity(p)
	if *id != expected {
		return fmt.Errorf("stale identity %s, current %s", id.String(), expected.String())
	}
	return nil
}

func stringSet(names []string) map[string]bool {
	out := make(map[string]bool, len(names))
	for _, n := range names {
		out[n] = true
	}
	return out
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
	id := Identity{PodUID: m.Pod.UID, PodGeneration: c.identityGeneration(m.Pod), Container: name, Attempt: c.Attempt + 1}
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
func (m *Machine) Handoff(v HandoffPayload) error {
	e, err := NewEvent(m.now(), EventGenerationHandoff, v)
	if err != nil {
		return err
	}
	return m.Commit(e)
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
func (m *Machine) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now().UTC()
}
