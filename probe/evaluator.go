package probe

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"sidecarhandoff/plan"
	"sidecarhandoff/state"
)

type Observation struct {
	Identity state.Identity `json:"identity"`
	Kind     string         `json:"kind"`
	Success  bool           `json:"success"`
	Message  string         `json:"message,omitempty"`
	At       time.Time      `json:"at"`
}

type Runner interface {
	Run(context.Context, plan.ProbePolicy) (bool, string)
}

type DefaultRunner struct{ Client *http.Client }

func (r DefaultRunner) Run(ctx context.Context, p plan.ProbePolicy) (bool, string) {
	switch p.Kind {
	case "exec":
		if len(p.Command) == 0 {
			return false, "empty exec probe"
		}
		cmd := exec.CommandContext(ctx, p.Command[0], p.Command[1:]...)
		out, err := cmd.CombinedOutput()
		text := strings.TrimSpace(string(out))
		if err != nil {
			return false, strings.TrimSpace(err.Error() + " " + text)
		}
		return true, text
	case "tcp":
		if len(p.Command) != 1 {
			return false, "tcp probe command must contain host:port"
		}
		d := net.Dialer{}
		conn, err := d.DialContext(ctx, "tcp", p.Command[0])
		if err != nil {
			return false, err.Error()
		}
		conn.Close()
		return true, "connected"
	case "http":
		if len(p.Command) != 1 {
			return false, "http probe command must contain url"
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.Command[0], nil)
		if err != nil {
			return false, err.Error()
		}
		client := r.Client
		if client == nil {
			client = &http.Client{Timeout: p.Timeout}
		}
		resp, err := client.Do(req)
		if err != nil {
			return false, err.Error()
		}
		resp.Body.Close()
		ok := resp.StatusCode >= 200 && resp.StatusCode < 400
		return ok, resp.Status
	case "always":
		return true, "configured success"
	default:
		return false, "unknown probe kind " + p.Kind
	}
}

type Verdict struct {
	Ready          bool
	LostReady      bool
	ReachedFailure bool
}

func Evaluate(c *state.ContainerState, policy plan.ProbePolicy, kind string, success bool) Verdict {
	p := policy.Normalize()
	v := Verdict{}
	if kind == "startup" {
		if success && c.Probes.StartupSuccess+1 >= p.SuccessThreshold {
			v.Ready = true
		}
		if !success && c.Probes.StartupFailure+1 >= p.FailureThreshold {
			v.ReachedFailure = true
		}
	}
	if kind == "readiness" {
		if success && c.Probes.ReadinessSuccess+1 >= p.SuccessThreshold {
			v.Ready = true
		}
		if !success && c.Probes.ReadinessFailure+1 >= p.FailureThreshold {
			v.LostReady = true
			v.ReachedFailure = true
		}
	}
	return v
}

type Clock interface {
	Now() time.Time
	After(time.Duration) <-chan time.Time
}
type RealClock struct{}

func (RealClock) Now() time.Time                         { return time.Now().UTC() }
func (RealClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

type FakeClock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []waiter
}
type waiter struct {
	at time.Time
	ch chan time.Time
}

func NewFakeClock(now time.Time) *FakeClock { return &FakeClock{now: now} }
func (f *FakeClock) Now() time.Time         { f.mu.Lock(); defer f.mu.Unlock(); return f.now }
func (f *FakeClock) After(d time.Duration) <-chan time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch := make(chan time.Time, 1)
	at := f.now.Add(d)
	if d <= 0 {
		ch <- f.now
		close(ch)
	} else {
		f.waiters = append(f.waiters, waiter{at, ch})
	}
	return ch
}
func (f *FakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	f.now = f.now.Add(d)
	var keep []waiter
	for _, w := range f.waiters {
		if !w.at.After(f.now) {
			w.ch <- f.now
			close(w.ch)
		} else {
			keep = append(keep, w)
		}
	}
	f.waiters = keep
	f.mu.Unlock()
}

type Scheduler struct {
	Clock  Clock
	Runner Runner
}

func (s Scheduler) Observe(ctx context.Context, id state.Identity, kind string, p plan.ProbePolicy) (Observation, error) {
	if !id.Valid() {
		return Observation{}, errors.New("invalid probe identity")
	}
	p = p.Normalize()
	clock := s.Clock
	if clock == nil {
		clock = RealClock{}
	}
	runner := s.Runner
	if runner == nil {
		runner = DefaultRunner{}
	}
	if p.InitialDelay > 0 {
		select {
		case <-ctx.Done():
			return Observation{}, ctx.Err()
		case <-clock.After(p.InitialDelay):
		}
	}
	probeCtx, cancel := context.WithTimeout(ctx, p.Timeout)
	defer cancel()
	ok, msg := runner.Run(probeCtx, p)
	return Observation{Identity: id, Kind: kind, Success: ok, Message: msg, At: clock.Now()}, nil
}

func ParseTCP(address string) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	if host == "" {
		return errors.New("missing host")
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("invalid port %q", port)
	}
	return nil
}
