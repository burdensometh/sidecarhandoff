package terminate

import (
	"context"
	"fmt"
	"sync"
	"time"

	"sidecarhandoff/state"
)

type Handle interface {
	Identity() state.Identity
	Signal(string) error
	Kill() error
	Done() <-chan state.ExitReceipt
}

type Result struct {
	Container string            `json:"container"`
	Receipt   state.ExitReceipt `json:"receipt"`
	Forced    bool              `json:"forced"`
	Error     string            `json:"error,omitempty"`
}

type Runner struct{ Now func() time.Time }

func (r Runner) Execute(ctx context.Context, p ShutdownPlan, handles map[string]Handle, signal string) ([]Result, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	if signal == "" {
		signal = "TERM"
	}
	var all []Result
	for _, wave := range p.Waves() {
		results := make([]Result, len(wave))
		var wg sync.WaitGroup
		for i, stop := range wave {
			wg.Add(1)
			go func(i int, s Stop) {
				defer wg.Done()
				h := handles[s.Container]
				if h == nil {
					results[i] = Result{Container: s.Container, Error: "missing process handle"}
					return
				}
				if h.Identity() != s.Identity {
					results[i] = Result{Container: s.Container, Error: "stale process handle"}
					return
				}
				if err := h.Signal(signal); err != nil {
					results[i] = Result{Container: s.Container, Error: err.Error()}
					return
				}
				softTimer := time.NewTimer(until(s.SoftDeadline))
				defer softTimer.Stop()
				hardTimer := time.NewTimer(until(s.HardDeadline))
				defer hardTimer.Stop()
				select {
				case receipt := <-h.Done():
					results[i] = Result{Container: s.Container, Receipt: receipt}
				case <-softTimer.C:
					if err := h.Kill(); err != nil {
						results[i] = Result{Container: s.Container, Forced: true, Error: err.Error()}
						return
					}
					select {
					case receipt := <-h.Done():
						results[i] = Result{Container: s.Container, Receipt: receipt, Forced: true}
					case <-hardTimer.C:
						results[i] = Result{Container: s.Container, Forced: true, Error: "no exit receipt before hard deadline"}
					case <-ctx.Done():
						results[i] = Result{Container: s.Container, Forced: true, Error: ctx.Err().Error()}
					}
				case <-hardTimer.C:
					results[i] = Result{Container: s.Container, Error: "hard deadline elapsed"}
				case <-ctx.Done():
					results[i] = Result{Container: s.Container, Error: ctx.Err().Error()}
				}
			}(i, stop)
		}
		wg.Wait()
		all = append(all, results...)
	}
	for _, v := range all {
		if v.Error != "" {
			return all, fmt.Errorf("shutdown incomplete: %s: %s", v.Container, v.Error)
		}
	}
	return all, nil
}

func until(t time.Time) time.Duration {
	d := time.Until(t)
	if d < 0 {
		return 0
	}
	return d
}
