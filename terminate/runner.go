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
	// Signal is the stop signal actually requested for this container
	// (e.g. TERM or the container's configured stop_signal). The Receipt's
	// own Signal field records the signal that terminated the process, if any.
	Signal string `json:"signal,omitempty"`
	Forced bool   `json:"forced"`
	Error  string `json:"error,omitempty"`
}

type Runner struct {
	// Now optionally overrides the clock used for... (timers remain real).
	Now func() time.Time
}

// Execute runs the plan wave by wave. Waves are barriers: every stop in a
// wave reaches a terminal outcome (clean receipt, forced-kill receipt, or
// error) before the next wave is signalled. Stops within a wave run
// concurrently.
//
// For each stop the effective signal is Stop.Signal when set, otherwise the
// signal argument (default TERM). The soft deadline is the graceful-expiry
// point: a receipt before it is a clean soft stop; once it passes the runner
// sends SIGKILL and waits for the real exit receipt up to the shared hard
// deadline. Force is therefore only used after the soft period has elapsed.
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
				results[i] = r.runStop(ctx, s, handles[s.Container], signal)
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

func (r Runner) runStop(ctx context.Context, s Stop, h Handle, fallbackSignal string) Result {
	res := Result{Container: s.Container}
	if h == nil {
		res.Error = "missing process handle"
		return res
	}
	if h.Identity() != s.Identity {
		res.Error = "stale process handle"
		return res
	}
	sig := s.Signal
	if sig == "" {
		sig = fallbackSignal
	}
	if sig == "" {
		sig = "TERM"
	}
	res.Signal = sig

	// One subscription per stop. Runtime handles fan the single real exit
	// receipt out to every subscriber (the coordinator watcher included);
	// test doubles return their own channel.
	doneCh := h.Done()

	if err := h.Signal(sig); err != nil {
		// The process may have exited in the window between planning and the
		// signal (or the signal raced its natural exit). If its real receipt
		// is already available, record that soft completion instead of
		// failing the stop.
		select {
		case receipt, ok := <-doneCh:
			if ok && receipt.Identity == s.Identity {
				res.Receipt = receipt
				return res
			}
		default:
		}
		res.Error = err.Error()
		return res
	}

	softTimer := time.NewTimer(until(s.SoftDeadline))
	defer softTimer.Stop()
	hardTimer := time.NewTimer(until(s.HardDeadline))
	defer hardTimer.Stop()

	// The initial wait is bounded by the soft deadline (Validate guarantees
	// SoftDeadline <= HardDeadline). The hard timer only bounds the wait for
	// the receipt after escalation to SIGKILL.
	select {
	case receipt, ok := <-doneCh:
		if !ok {
			res.Error = "exit receipt channel closed without receipt"
			return res
		}
		res.Receipt = receipt
		return res
	case <-softTimer.C:
		// The soft grace expired. If the receipt landed at the same instant,
		// honour the clean exit instead of forcing.
		select {
		case receipt, ok := <-doneCh:
			if ok {
				res.Receipt = receipt
				return res
			}
		default:
		}
		if err := h.Kill(); err != nil {
			res.Forced = true
			res.Error = err.Error()
			return res
		}
		res.Forced = true
		select {
		case receipt, ok := <-doneCh:
			if !ok {
				res.Error = "exit receipt channel closed after kill"
				return res
			}
			res.Receipt = receipt
			return res
		case <-hardTimer.C:
			res.Error = "no exit receipt before hard deadline"
			return res
		case <-ctx.Done():
			res.Error = ctx.Err().Error()
			return res
		}
	case <-ctx.Done():
		res.Error = ctx.Err().Error()
		return res
	}
}

func until(t time.Time) time.Duration {
	d := time.Until(t)
	if d < 0 {
		return 0
	}
	return d
}
