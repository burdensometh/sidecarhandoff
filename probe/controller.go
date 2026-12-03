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
	// Lock, when set, is held for every Machine mutation from a probe
	// goroutine. The runtime coordinator supplies its own mutex so probe
	// observations cannot race orchestration on the same PodState.
	Lock   func()
	Unlock func()
	mu     sync.Mutex
	active map[string]context.CancelFunc
}

func (c *Controller) key(id state.Identity, kind string) string { return id.String() + "/" + kind }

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
			if c.Lock != nil {
				c.Lock()
			}
			m := c.Machine
			cur, curErr := m.Pod.CurrentIdentity(id.Container)
			if curErr != nil || cur != id {
				if c.Unlock != nil {
					c.Unlock()
				}
				return
			}
			container := m.Pod.Containers[id.Container]
			verdict := Evaluate(container, p, kind, obs.Success)
			err = m.Probe(id, kind, obs.Success, obs.Message)
			if err == nil && verdict.Ready {
				err = m.Ready(id)
			}
			if c.Unlock != nil {
				c.Unlock()
			}
			if err != nil {
				return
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
