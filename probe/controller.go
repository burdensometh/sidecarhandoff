package probe

import (
	"context"
	"fmt"
	"sync"
	"time"

	"sidecarhandoff/plan"
	"sidecarhandoff/state"
)

type Controller struct {
	Scheduler Scheduler
	Machine   *state.Machine
	// WithMachine, if set, serializes every machine access made by a probe
	// goroutine with the owner's other commits (for example the coordinator's
	// mutex). Without it the machine is touched directly.
	WithMachine func(func(*state.Machine))
	// OnReadmit, if set, is invoked after a fresh probe verdict restores the
	// admission of a sidecar whose maintenance has ended. It must not block:
	// implementations typically schedule a StartEligible sweep asynchronously.
	OnReadmit func(identity state.Identity)
	mu        sync.Mutex
	active    map[string]context.CancelFunc
}

func (c *Controller) key(id state.Identity, kind string) string { return id.String() + "/" + kind }

// withMachine runs fn against the live machine, serialized through WithMachine
// when the owner supplies one, so probe goroutines never commit concurrently
// with coordinator-owned events.
func (c *Controller) withMachine(fn func(*state.Machine) error) error {
	if c.WithMachine != nil {
		var err error
		c.WithMachine(func(m *state.Machine) { err = fn(m) })
		return err
	}
	return fn(c.Machine)
}

func (c *Controller) Start(ctx context.Context, id state.Identity, kind string, policy plan.ProbePolicy, onVerdict func(Verdict)) error {
	if c.Machine == nil || c.Machine.Pod == nil {
		return fmt.Errorf("probe controller has no machine")
	}
	current, err := c.Machine.Pod.CurrentIdentity(id.Container)
	if err != nil {
		return err
	}
	if current != id {
		return fmt.Errorf("cannot start stale probe %s", id.String())
	}
	if kind != "startup" && kind != "readiness" {
		return fmt.Errorf("invalid probe kind %s", kind)
	}
	c.mu.Lock()
	if c.active == nil {
		c.active = map[string]context.CancelFunc{}
	}
	key := c.key(id, kind)
	if _, ok := c.active[key]; ok {
		c.mu.Unlock()
		return fmt.Errorf("probe already active for %s", key)
	}
	runCtx, cancel := context.WithCancel(ctx)
	c.active[key] = cancel
	c.mu.Unlock()
	go func() {
		defer func() { c.mu.Lock(); delete(c.active, key); c.mu.Unlock() }()
		p := policy.Normalize()
		for {
			obs, err := c.Scheduler.Observe(runCtx, id, kind, p)
			if err != nil {
				return
			}
			stale := false
			verdict := Verdict{}
			readmitted := false
			err = c.withMachine(func(m *state.Machine) error {
				cur, curErr := m.Pod.CurrentIdentity(id.Container)
				if curErr != nil || cur != id {
					stale = true
					return nil
				}
				container := m.Pod.Containers[id.Container]
				verdict = Evaluate(container, p, kind, obs.Success)
				if perr := m.Probe(id, kind, obs.Success, obs.Message); perr != nil {
					return perr
				}
				if verdict.Ready {
					if perr := m.Ready(id); perr != nil {
						return perr
					}
				}
				// A fresh successful verdict after the maintenance window closed
				// is the only evidence allowed to reopen admission. The state
				// machine fences verdicts observed before the window ended.
				if obs.Success && verdict.Ready {
					if mt := m.Pod.Containers[id.Container].Maintenance; mt != nil && mt.AwaitingReadmission() {
						if rerr := m.Readmit(id); rerr == nil {
							readmitted = true
						}
					}
				}
				return nil
			})
			cb := c.OnReadmit
			if stale {
				return
			}
			if err != nil {
				return
			}
			if readmitted && cb != nil {
				cb(id)
			}
			if onVerdict != nil {
				onVerdict(verdict)
			}
			if verdict.Ready && kind == "startup" {
				return
			}
			select {
			case <-runCtx.Done():
				return
			case <-c.Scheduler.Clock.After(p.Period):
			}
		}
	}()
	return nil
}

func (c *Controller) Stop(id state.Identity, kind string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cancel := c.active[c.key(id, kind)]; cancel != nil {
		cancel()
	}
}
func (c *Controller) StopAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, cancel := range c.active {
		cancel()
	}
	c.active = map[string]context.CancelFunc{}
}
func (c *Controller) Active() int { c.mu.Lock(); defer c.mu.Unlock(); return len(c.active) }

// IsActive reports whether a probe of the given kind is scheduled for the identity.
func (c *Controller) IsActive(id state.Identity, kind string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.active[c.key(id, kind)]
	return ok
}

type ScriptedRunner struct {
	mu       sync.Mutex
	Results  []bool
	Messages []string
	Calls    int
}

func (r *ScriptedRunner) Run(ctx context.Context, p plan.ProbePolicy) (bool, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	i := r.Calls
	r.Calls++
	if i >= len(r.Results) {
		return false, "script exhausted"
	}
	msg := ""
	if i < len(r.Messages) {
		msg = r.Messages[i]
	}
	return r.Results[i], msg
}
func (r *ScriptedRunner) Count() int { r.mu.Lock(); defer r.mu.Unlock(); return r.Calls }

var _ Clock = RealClock{}
var _ Runner = DefaultRunner{}
var _ = time.Second
