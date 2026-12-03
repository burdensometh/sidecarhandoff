package runtime

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"sidecarhandoff/plan"
	"sidecarhandoff/state"
)

type Process interface {
	Identity() state.Identity
	PID() int
	Signal(string) error
	Kill() error
	Done() <-chan state.ExitReceipt
}
type Starter interface {
	Start(context.Context, state.Identity, plan.Container, io.Writer) (Process, error)
}

type OSStarter struct {
	Dir     string
	BaseEnv []string
	Now     func() time.Time
}

func (s OSStarter) Start(ctx context.Context, id state.Identity, c plan.Container, output io.Writer) (Process, error) {
	if !id.Valid() {
		return nil, errors.New("invalid process identity")
	}
	if len(c.Command) == 0 {
		return nil, errors.New("empty process command")
	}
	cmd := exec.CommandContext(ctx, c.Command[0], c.Command[1:]...)
	cmd.Dir = s.Dir
	cmd.Env = append(os.Environ(), s.BaseEnv...)
	cmd.Env = append(cmd.Env, c.Env...)
	cmd.Env = append(cmd.Env, "SIDECARHANDOFF_ID="+id.String())
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		return nil, err
	}
	p := &OSProcess{id: id, cmd: cmd, hub: newReceiptHub(), now: s.Now}
	if p.now == nil {
		p.now = func() time.Time { return time.Now().UTC() }
	}
	if output == nil {
		output = io.Discard
	}
	go copyLines(output, id.Container, "stdout", stdout)
	go copyLines(output, id.Container, "stderr", stderr)
	go p.wait()
	return p, nil
}

func copyLines(w io.Writer, name, stream string, r io.Reader) {
	s := bufio.NewScanner(r)
	for s.Scan() {
		fmt.Fprintf(w, "%s %s %s\n", name, stream, s.Text())
	}
}

// receiptHub fans the single observed exit receipt out to every subscriber.
// The coordinator's process watcher and the terminate runner both consume
// Done(); a plain one-shot channel would let one consumer steal the receipt
// and leave the other with a zero value from a closed channel.
type receiptHub struct {
	mu      sync.Mutex
	have    bool
	receipt state.ExitReceipt
	subs    []chan state.ExitReceipt
}

func newReceiptHub() *receiptHub { return &receiptHub{} }

func (h *receiptHub) subscribe() <-chan state.ExitReceipt {
	ch := make(chan state.ExitReceipt, 1)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.have {
		ch <- h.receipt
		close(ch)
	} else {
		h.subs = append(h.subs, ch)
	}
	return ch
}

func (h *receiptHub) publish(r state.ExitReceipt) {
	h.mu.Lock()
	if h.have {
		h.mu.Unlock()
		return
	}
	h.have = true
	h.receipt = r
	subs := h.subs
	h.subs = nil
	h.mu.Unlock()
	for _, ch := range subs {
		// Every subscriber channel is buffered with capacity one, so the
		// send never blocks even if the consumer has not scheduled yet.
		ch <- r
		close(ch)
	}
}

type OSProcess struct {
	id  state.Identity
	cmd *exec.Cmd
	hub *receiptHub
	now func() time.Time
}

func (p *OSProcess) Identity() state.Identity { return p.id }
func (p *OSProcess) PID() int {
	if p.cmd == nil || p.cmd.Process == nil {
		return 0
	}
	return p.cmd.Process.Pid
}
func (p *OSProcess) Done() <-chan state.ExitReceipt { return p.hub.subscribe() }
func (p *OSProcess) Signal(name string) error {
	if p.cmd == nil || p.cmd.Process == nil {
		return errors.New("process unavailable")
	}
	sig, err := parseSignal(name)
	if err != nil {
		return err
	}
	return p.cmd.Process.Signal(sig)
}
func (p *OSProcess) Kill() error {
	if p.cmd == nil || p.cmd.Process == nil {
		return errors.New("process unavailable")
	}
	return p.cmd.Process.Kill()
}
func (p *OSProcess) wait() {
	err := p.cmd.Wait()
	code := 0
	signal := ""
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			code = exit.ExitCode()
			if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() {
				signal = status.Signal().String()
			}
		} else {
			code = -1
		}
	}
	receipt := state.ExitReceipt{Identity: p.id, ExitCode: code, Signal: signal, ObservedAt: p.now()}
	p.hub.publish(receipt)
}

func parseSignal(name string) (os.Signal, error) {
	name = strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(name)), "SIG")
	if runtime.GOOS == "windows" {
		if name == "KILL" || name == "TERM" || name == "INT" {
			return os.Kill, nil
		}
		return nil, fmt.Errorf("signal %s unsupported on windows", name)
	}
	signals := map[string]syscall.Signal{"TERM": syscall.SIGTERM, "INT": syscall.SIGINT, "KILL": syscall.SIGKILL, "HUP": syscall.SIGHUP, "QUIT": syscall.SIGQUIT}
	if sig, ok := signals[name]; ok {
		return sig, nil
	}
	if n, err := strconv.Atoi(name); err == nil {
		return syscall.Signal(n), nil
	}
	return nil, fmt.Errorf("unknown signal %q", name)
}

type SimStarter struct {
	mu        sync.Mutex
	NextPID   int
	Processes map[string]*SimProcess
	Fail      map[string]error
	Now       func() time.Time
}

func (s *SimStarter) Start(ctx context.Context, id state.Identity, c plan.Container, out io.Writer) (Process, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.Fail[c.Name]; err != nil {
		return nil, err
	}
	if s.NextPID == 0 {
		s.NextPID = 1000
	}
	s.NextPID++
	p := &SimProcess{id: id, pid: s.NextPID, hub: newReceiptHub(), now: s.Now}
	if p.now == nil {
		p.now = func() time.Time { return time.Now().UTC() }
	}
	if s.Processes == nil {
		s.Processes = map[string]*SimProcess{}
	}
	s.Processes[id.String()] = p
	return p, nil
}

type SimProcess struct {
	id      state.Identity
	pid     int
	hub     *receiptHub
	mu      sync.Mutex
	closed  bool
	Signals []string
	now     func() time.Time
}

func (p *SimProcess) Identity() state.Identity       { return p.id }
func (p *SimProcess) PID() int                       { return p.pid }
func (p *SimProcess) Done() <-chan state.ExitReceipt { return p.hub.subscribe() }
func (p *SimProcess) Signal(s string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return os.ErrProcessDone
	}
	p.Signals = append(p.Signals, s)
	return nil
}
func (p *SimProcess) Kill() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return os.ErrProcessDone
	}
	p.Signals = append(p.Signals, "KILL")
	p.finishLocked(137, "KILL")
	return nil
}
func (p *SimProcess) Finish(code int) { p.mu.Lock(); defer p.mu.Unlock(); p.finishLocked(code, "") }
func (p *SimProcess) finishLocked(code int, signal string) {
	if p.closed {
		return
	}
	p.closed = true
	p.hub.publish(state.ExitReceipt{Identity: p.id, ExitCode: code, Signal: signal, ObservedAt: p.now()})
}
